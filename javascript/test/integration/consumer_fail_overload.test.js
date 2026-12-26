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

// Failure: more data than the application can take: a slow application on a
// large backlog, records larger than the fetch limits. The consumer fetches
// a partition again only once the application has taken what it fetched
// before, so what it holds stays bounded; pause() stops the fetching; a
// record larger than the limits still comes, alone.

const assert = require('node:assert/strict');

const {
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  pollUntil,
  produce,
  sleep,
  stringConsumer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('overload');

/**
 * The fetch requests `consumer` has sent: the client's fetch-total metric.
 *
 * @param {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} consumer
 */
function fetches(consumer) {
  const found = [...consumer.metrics()].find(
    ([name]) => name.name() === 'fetch-total' && name.group() === 'consumer-fetch-manager-metrics' && name.tags().size === 1,
  );
  assert.ok(found, 'the fetch-total metric');
  return Number(found[1].metricValue());
}

it(
  'pause() stops the fetching: no fetch request and no record while paused, though records arrive; after resume() they all come, in order',
  async () => {
    const topic = await newTopic('ticks');
    await produce(topic, values('before', 10));
    const consumer = stringConsumer(appConfigs(freshName('group')));
    await consumer.subscribe([topic]);
    /** @type {string[]} */
    const read = [];
    await pollUntil(
      consumer,
      () => read.length === 10,
      (record) => void read.push(String(record.value)),
      'the first ten records',
    );
    await consumer.pause(consumer.assignment());
    // A fetch sent before the pause may still answer.
    await consumer.poll(1000);
    const before = fetches(consumer);
    await produce(topic, values('during', 50));
    let whilePaused = 0;
    const until = Date.now() + 3000;
    while (Date.now() < until) whilePaused += (await consumer.poll(200)).count();
    assert.equal(whilePaused, 0);
    assert.equal(fetches(consumer), before, 'fetch requests sent while paused');

    await consumer.resume(consumer.paused());
    await pollUntil(
      consumer,
      () => read.length === 60,
      (record) => void read.push(String(record.value)),
      'the fifty records written while paused',
    );
    assert.deepEqual(
      read,
      [...values('before', 10), ...values('during', 50)].map((r) => r.value),
    );
  },
  TIMEOUT,
);

it(
  'records of 900 KB with fetch limits of 64 KB: each still comes, whole',
  async () => {
    const topic = await newTopic('blobs');
    const size = 900 * 1024;
    const blobs = ['a', 'b', 'c'].map((c) => c.repeat(size));
    await produce(
      topic,
      blobs.map((value) => ({ value })),
    );
    const consumer = stringConsumer(appConfigs(freshName('group'), { 'max.partition.fetch.bytes': 65536, 'fetch.max.bytes': 65536 }));
    await consumer.subscribe([topic]);
    /** @type {string[]} */
    const read = [];
    await pollUntil(
      consumer,
      () => read.length === 3,
      (record) => void read.push(String(record.value)),
      'the three large records',
    );
    assert.deepEqual(
      read.map((v) => [v.length, v[0], v[v.length - 1]]),
      [
        [size, 'a', 'a'],
        [size, 'b', 'b'],
        [size, 'c', 'c'],
      ],
    );
  },
  TIMEOUT,
);

it(
  'a slow application on a 3 MB backlog: the consumer fetches only as fast as the application takes the records, not the whole backlog ahead',
  async () => {
    const topic = await newTopic('backlog');
    const count = 3000;
    await produce(
      topic,
      Array.from({ length: count }, (_, i) => ({ value: String(i).padStart(1024, '.') })),
    );
    const limit = 32768;
    const consumer = stringConsumer(
      appConfigs(freshName('group'), { 'max.poll.records': 10, 'max.partition.fetch.bytes': limit, 'fetch.max.bytes': limit }),
    );
    await consumer.subscribe([topic]);
    let taken = 0;
    while (taken < 300) {
      taken += (await consumer.poll(200)).count();
      await sleep(10);
    }
    // Each fetch brings at least one of the producer's 16 KB batches, about
    // 15 records; a consumer that fetched ahead of the application would
    // have the 3 MB backlog, about a hundred fetches, by now.
    const sent = fetches(consumer);
    assert.ok(sent <= Math.ceil(taken / 15) + 3, `${sent} fetches for ${taken} records taken`);
  },
  TIMEOUT,
);
