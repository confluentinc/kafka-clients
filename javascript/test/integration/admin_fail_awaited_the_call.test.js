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

// Failure: the application awaits the call itself, as in
// `await admin.createTopics([...])`, or its all(). Neither is a promise:
// createTopics() returns a result object at once and all() a KafkaFuture, so
// the application goes on before the topic is there, and hears nothing when
// the brokers refuse it, not even through an unhandled rejection. Here a
// deploy script ends with success and no topic, and a producer makes the
// topic with the brokers' defaults, one partition where twelve were wanted.
// The mistake hides well, because close() waits for the calls in progress. A
// script that ends with process.exit() is gone before it has sent the
// request, unless the brokers answer within a few milliseconds. The right
// way is `await admin.createTopics([...]).all().get()`. TypeScript accepts
// the wrong one; the lint rule @typescript-eslint/await-thenable finds it.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { CreateTopicsResult, NewTopic } = require('@confluentinc/kafka-javascript/admin');
const { KafkaFuture } = require('@confluentinc/kafka-javascript/common');
const { InvalidReplicationFactorError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  clientConfigs,
  freshName,
  sleep,
  startProcess,
  stringProducer,
  useCaseTests,
  withCluster,
  withSlowRequests,
} = require('./_use_cases');

useCaseTests('awaiting the call');
const it = SKIP_CLUSTER ? test.skip : test;

it(
  'the brokers refuse a topic of twelve partitions and three replicas: with only the call awaited, or its all(), nobody hears of it, and the producer that comes next gets a topic of one partition; with get() the application stops there',
  () =>
    withCluster({ serverProperties: { 'auto.create.topics.enable': 'true', 'num.partitions': '1' } }, async (cluster) => {
      const admin = adminClient(cluster.configs);
      const producer = stringProducer(cluster.configs);
      const topic = (/** @type {string} */ name) => new NewTopic({ name, numPartitions: 12, replicationFactor: 3 });

      const result = await admin.createTopics([topic('orders')]);
      assert.ok(result instanceof CreateTopicsResult, 'the call itself, which await does not wait for');
      const future = await admin.createTopics([topic('payments')]).all();
      assert.ok(future instanceof KafkaFuture);
      for (const name of ['orders', 'payments']) {
        await (await producer.send(new ProducerRecord({ topic: name, key: null, value: 'the first' }))).get();
        const made = (await admin.describeTopics([name]).allTopicNames()?.get())?.get(name);
        assert.equal(made?.partitions.length, 1, `${name} has the brokers' one partition, not twelve`);
      }

      await assert.rejects(
        admin
          .createTopics([topic('refunds')])
          .all()
          .get(),
        (e) => {
          assert.ok(e instanceof ExecutionError && e.cause instanceof InvalidReplicationFactorError, String(e));
          return true;
        },
      );
    }),
  TIMEOUT,
);

it(
  'five deploy scripts: without get() one ends with success although the brokers refused its topic, and one that calls process.exit() although it was never made, while close() waits for the third; with get() the script fails when the brokers refuse',
  async () => {
    const admin = adminClient();
    /**
     * Runs a deploy script against brokers that take half a second for its
     * first answer, as they may over a long way.
     *
     * @param {string} how
     * @param {number} replicationFactor
     */
    const deploy = async (how, replicationFactor) => {
      const name = freshName(how);
      const topics = [{ name, numPartitions: 1, replicationFactor }];
      const args = [JSON.stringify({ ...clientConfigs(), 'client.id': name }), JSON.stringify(topics), how];
      return withSlowRequests({ handler: 'handleTopicMetadataRequest', clientId: name, count: 1, delayMs: 500 }, async () => {
        const script = startProcess('_use_case_admin_app.js', args);
        const exitCode = await script.exited;
        assert.equal(script.stderr().includes('Unhandled'), false, script.stderr());
        return { how, replicationFactor, name, exitCode, said: script.events[0]?.event };
      });
    };
    const runs = await Promise.all([
      deploy('no-get', 1),
      deploy('no-get', 3),
      deploy('no-get-exit', 1),
      deploy('get', 1),
      deploy('get', 3),
    ]);
    // Long enough for a topic that is still being made.
    await sleep(1000);
    const names = await admin.listTopics().names().get();
    assert.deepEqual(
      runs.map(({ name, ...run }) => ({ ...run, there: names?.has(name) })),
      [
        { how: 'no-get', replicationFactor: 1, exitCode: 0, said: 'created', there: true },
        { how: 'no-get', replicationFactor: 3, exitCode: 0, said: 'created', there: false },
        { how: 'no-get-exit', replicationFactor: 1, exitCode: 0, said: 'created', there: false },
        { how: 'get', replicationFactor: 1, exitCode: 0, said: 'created', there: true },
        { how: 'get', replicationFactor: 3, exitCode: 1, said: 'failed', there: false },
      ],
    );
  },
  TIMEOUT,
);
