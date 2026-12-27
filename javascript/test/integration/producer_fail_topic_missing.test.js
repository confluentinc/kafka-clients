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

// Failure: the application writes to a topic that does not exist: a typo, or
// a topic not created yet in this environment. Where the brokers do not
// create topics on demand (auto.create.topics.enable=false, as production
// clusters are set), send() waits max.block.ms for the topic's metadata and
// the record then fails with Java's TimeoutError, "Topic <name> not present
// in metadata after <ms> ms.", whose cause is the broker's
// UnknownTopicOrPartitionError. send()'s own Promise resolves: the error is
// the future's and the callback's, so an application that only awaits
// send() never sees it. Where the brokers do create topics on demand, the
// producer asks for it, as Java's does, and the typo becomes a new topic with
// the brokers' defaults, without a word.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { TimeoutError, UnknownTopicOrPartitionError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { topicMetadata } = require('./_fetch_records');
const { SKIP, SKIP_CLUSTER, TIMEOUT, newTopic, readPartition, stringProducer, useCaseTests, withCluster } = require('./_use_cases');

useCaseTests('topic missing');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the topic missing use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const MAX_BLOCK_MS = 3000;

it(
  "auto-create off: the record fails after max.block.ms with Java's TimeoutError, caused by UnknownTopicOrPartitionError, through the future and the callback; send() itself resolves; the right topic still works",
  () =>
    withCluster({ serverProperties: { 'auto.create.topics.enable': 'false' } }, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      const typo = `${topic}s`;
      const producer = stringProducer({ ...cluster.configs, 'max.block.ms': MAX_BLOCK_MS });
      /** @type {(Error | null)[]} */
      const calls = [];
      const started = Date.now();
      const future = await producer.send({
        record: new ProducerRecord({ topic: typo, key: 'order-1', value: 'created' }),
        callback: ({ exception }) => void calls.push(exception),
      });
      const waited = Date.now() - started;
      assert.ok(waited >= MAX_BLOCK_MS - 100 && waited < MAX_BLOCK_MS + 5000, `send() resolved after ${waited} ms`);
      assert.equal(future.isDone(), true);

      /** @type {unknown} */
      let failure;
      await assert.rejects(future.get(), (e) => {
        assert.ok(e instanceof ExecutionError, String(e));
        failure = e.cause;
        return true;
      });
      assert.ok(failure instanceof TimeoutError, String(failure));
      assert.equal(failure.message, `Topic ${typo} not present in metadata after ${MAX_BLOCK_MS} ms.`);
      assert.ok(failure.cause instanceof UnknownTopicOrPartitionError, `caused by ${String(failure.cause)}`);
      assert.deepEqual(calls, [failure]);
      assert.equal((await topicMetadata(cluster.bootstrap, typo)).errorCode, 3, 'the typo is no topic');

      await (await producer.send(new ProducerRecord({ topic, key: 'order-1', value: 'created' }))).get();
      assert.deepEqual(
        (await readPartition(topic, 0, cluster.bootstrap)).map(({ value }) => value),
        ['created'],
      );
      await producer.close();
    }),
  TIMEOUT,
);

it(
  "auto-create on: the producer asks for the topic, as Java's does, and the typo becomes a new topic with the brokers' default partition count, holding the record",
  () =>
    withCluster({ serverProperties: { 'auto.create.topics.enable': 'true', 'num.partitions': '3' } }, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      const typo = `${topic}s`;
      const producer = stringProducer({ ...cluster.configs, 'max.block.ms': 30000 });
      const metadata = await (await producer.send(new ProducerRecord({ topic: typo, key: 'order-1', value: 'created' }))).get();
      await producer.close();
      assert.equal(metadata.topic, typo);
      const { errorCode, partitions } = await topicMetadata(cluster.bootstrap, typo);
      assert.deepEqual([errorCode, partitions.length], [0, 3]);
      assert.deepEqual(
        (await readPartition(typo, metadata.partition, cluster.bootstrap)).map(({ value }) => value),
        ['created'],
      );
      assert.deepEqual(await readPartition(topic, 0, cluster.bootstrap), [], 'the right topic got nothing');
    }),
  TIMEOUT,
);
