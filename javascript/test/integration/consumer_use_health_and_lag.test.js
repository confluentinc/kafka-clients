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

// Use case: an application reports its health and its lag, how far it is
// behind the end of the topic, to a dashboard or an autoscaler. It has four
// ways to measure it: currentLag(), from the end the client last learned; the
// end offsets minus its position; the end offsets minus its group's commit,
// what tools outside the application see; and the records-lag metric. They
// agree while it reads. While it is paused nothing is fetched, so currentLag
// keeps the last fetch's end until the application asks the broker for the end
// offsets, which, as in Java, bring it up to date; the records-lag metric
// waits for the next fetch. Its liveness shows in the last-poll-seconds-ago
// metric.

const assert = require('node:assert/strict');

const {
  TIMEOUT,
  appConfigs,
  freshName,
  metricValue,
  newTopic,
  nextBatch,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common').TopicPartition} TopicPartition */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} StringConsumer */

const it = useCaseTests('health and lag');

/**
 * The value of the consumer's metric `name` for `partition`, or null.
 *
 * @param {StringConsumer} consumer
 * @param {string} name
 * @param {TopicPartition} partition
 * @returns {number | null}
 */
function partitionMetric(consumer, name, partition) {
  const found = [...consumer.metrics()].find(
    ([metric]) =>
      metric.name() === name &&
      metric.group() === 'consumer-fetch-manager-metrics' &&
      metric.tags().get('topic') === partition.topic &&
      metric.tags().get('partition') === String(partition.partition),
  );
  return found ? Number(found[1].metricValue()) : null;
}

/**
 * What the application's health check reports for `partition`.
 *
 * @param {StringConsumer} consumer
 * @param {TopicPartition} partition
 */
async function health(consumer, partition) {
  const end = (await consumer.endOffsets([partition])).get(partition) ?? 0n;
  const committed = (await consumer.committed([partition])).get(partition)?.offset ?? 0n;
  return {
    currentLag: await consumer.currentLag(partition),
    positionLag: end - (await consumer.position(partition)),
    groupLag: end - committed,
    recordsLag: partitionMetric(consumer, 'records-lag', partition),
  };
}

it(
  'after reading 5 of 20 records the lag is 15 by currentLag, by the end offsets minus the position or the commit, and by the records-lag metric; after catching up it is 0 by each',
  async () => {
    const topic = await newTopic('events');
    const partition = tp(topic);
    await produce(topic, values('event', 20));
    const consumer = stringConsumer(appConfigs(freshName('group'), { 'max.poll.records': 5 }));
    await consumer.subscribe([topic]);

    assert.equal((await nextBatch(consumer)).count(), 5);
    await consumer.commitSync();
    assert.deepEqual(await health(consumer, partition), { currentLag: 15n, positionLag: 15n, groupLag: 15n, recordsLag: 15 });
    assert.equal(metricValue(consumer, 'records-lag-max'), 15);

    let read = 5;
    await pollUntil(
      consumer,
      () => read >= 20,
      () => void read++,
      'catching up',
    );
    await consumer.commitSync();
    assert.deepEqual(await health(consumer, partition), { currentLag: 0n, positionLag: 0n, groupLag: 0n, recordsLag: 0 });
    assert.ok(consumer.assignment().has(partition), 'live: the partition is assigned');
    const sincePoll = metricValue(consumer, 'last-poll-seconds-ago', 'consumer-metrics');
    assert.ok(sincePoll !== null && sincePoll < 5, `live: last poll ${sincePoll} s ago`);
  },
  TIMEOUT,
);

it(
  "while the application is paused and records keep coming, currentLag keeps the last fetch's end until the application asks for the end offsets, which show the lag growing and, as in Java, bring currentLag up to date; the metric waits for the next fetch",
  async () => {
    const topic = await newTopic('events');
    const partition = tp(topic);
    await produce(topic, values('event', 20));
    const consumer = stringConsumer(appConfigs(freshName('group'), { 'max.poll.records': 5 }));
    await consumer.subscribe([topic]);
    let read = 0;
    await pollUntil(
      consumer,
      () => read >= 20,
      () => void read++,
      'reading the first twenty',
    );
    await consumer.commitSync();

    await consumer.pause([partition]);
    await produce(topic, values('while-paused', 10));
    // The paused application still polls, and gets nothing.
    assert.equal((await consumer.poll(500)).count(), 0);
    assert.equal(await consumer.currentLag(partition), 0n, "currentLag: the last fetch's end");
    // health() asks the broker for the end offsets first, and that lookup
    // updates the end currentLag uses, as Java's OffsetsRequestManager does.
    assert.deepEqual(await health(consumer, partition), { currentLag: 10n, positionLag: 10n, groupLag: 10n, recordsLag: 0 });

    await consumer.resume([partition]);
    assert.equal((await nextBatch(consumer)).count(), 5);
    assert.deepEqual(await health(consumer, partition), { currentLag: 5n, positionLag: 5n, groupLag: 10n, recordsLag: 5 });
  },
  TIMEOUT,
);
