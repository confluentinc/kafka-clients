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

// Use case: an application starts before Kafka does, as with docker compose
// or after a power cut, so it waits for Kafka first and then creates its
// topics. There are two ways. It can ask who is in the cluster with a short
// time limit, again and again up to a limit of its own, and log each try; or
// it can make its first call with a long time limit and let the client keep
// trying. One admin client is enough for the whole wait. When Kafka never
// comes, the application stops at its limit with a clear error. A host name
// that nobody knows yet, as when Kafka's container does not exist, fails
// earlier: Admin.create itself throws, so the loop has to create the client
// too.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { CreateTopicsOptions, DescribeClusterOptions, NewTopic } = require('@confluentinc/kafka-javascript/admin');
const { ConfigError } = require('@confluentinc/kafka-javascript/common/config');
const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const {
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  freshName,
  produce,
  readPartition,
  sleep,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

const it = useCaseTests('wait for Kafka at startup');
const itWithCluster = SKIP_CLUSTER ? test.skip : test;

const TRY_MS = 1000;

/**
 * Asks Kafka who is in the cluster, `TRY_MS` at a time, until it answers;
 * throws the last error once `limitMs` has passed.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').AdminClientConfigs} configs
 * @param {number} limitMs
 */
async function waitForKafka(configs, limitMs) {
  const deadline = Date.now() + limitMs;
  /** @type {import('@confluentinc/kafka-javascript/admin').Admin | undefined} */
  let admin;
  for (let failed = 0; ; failed++) {
    const started = Date.now();
    try {
      admin ??= adminClient(configs);
      const nodes = await admin
        .describeCluster(new DescribeClusterOptions({ timeoutMs: TRY_MS }))
        .nodes()
        .get();
      return { admin, failed, brokers: nodes?.length ?? 0 };
    } catch (e) {
      const notYet =
        (e instanceof ExecutionError && e.cause instanceof TimeoutError) || (e instanceof KafkaError && e.cause instanceof ConfigError);
      if (!notYet || Date.now() >= deadline) {
        await admin?.close();
        throw e;
      }
    }
    // A create that throws returns at once: do not spin.
    await sleep(Math.max(0, started + TRY_MS - Date.now()));
  }
}

itWithCluster(
  'two applications start while Kafka is down: one asks again every second, the other makes one call with a long limit; both go on when Kafka comes up, with the client they started with, and create their topics',
  () =>
    withCluster({}, async (cluster) => {
      await cluster.stopBroker(0);
      const looping = waitForKafka(cluster.configs, 60_000);
      const topic = freshName('orders');
      const patient = adminClient(cluster.configs);
      const single = patient
        .createTopics({
          newTopics: [new NewTopic({ name: topic, numPartitions: 3, replicationFactor: 1 })],
          options: new CreateTopicsOptions({ timeoutMs: 60_000 }),
        })
        .numPartitions(topic)
        .get();
      let done = 0;
      for (const each of [looping, single])
        each.then(
          () => done++,
          () => done++,
        );

      await sleep(3500);
      assert.equal(done, 0, 'neither application goes on while Kafka is down');
      const restarted = Date.now();
      await cluster.startBroker(0);
      const { admin, failed, brokers } = await looping;
      assert.equal(await single, 3);
      console.log(`Kafka was up ${Date.now() - restarted} ms after its start; the loop had failed ${failed} times`);
      assert.ok(failed >= 3, `${failed} failed tries in 3.5 s`);
      assert.equal(brokers, 1);

      // The client that failed those tries creates the topic and works on.
      const second = freshName('invoices');
      await admin
        .createTopics([new NewTopic({ name: second, numPartitions: 1, replicationFactor: 1 })])
        .all()
        .get();
      for (const name of [topic, second]) await produce(name, values('first', 3), cluster.configs);
      for (const name of [topic, second])
        assert.deepEqual(
          (await readPartition(name, 0, cluster.bootstrap)).map(({ value }) => value),
          ['first-0', 'first-1', 'first-2'],
        );
      await patient.close();
      await admin.close();
    }),
  TIMEOUT,
);

it(
  'Kafka never comes: the application stops at its own limit with a TimeoutError that names the call, and its client is closed',
  async () => {
    const started = Date.now();
    // Nothing listens on port 1.
    await assert.rejects(waitForKafka({ 'bootstrap.servers': '127.0.0.1:1' }, 3000), (error) => {
      assert.ok(error instanceof ExecutionError);
      assert.ok(error.cause instanceof TimeoutError, String(error.cause));
      assert.equal(error.cause.message, 'Timed out waiting for a node assignment. Call: listNodes');
      return true;
    });
    const took = Date.now() - started;
    assert.ok(took >= 3000 && took < 8000, `gave up after ${took} ms`);
  },
  TIMEOUT,
);

it(
  "a host name nobody knows yet: Admin.create throws, with the reason in its cause, before any call; a loop that creates the client in each try stops at the application's limit too",
  async () => {
    const configs = { 'bootstrap.servers': 'no-such-kafka.invalid:9092' };
    assert.throws(
      () => adminClient(configs),
      (error) => {
        assert.ok(error instanceof KafkaError);
        assert.equal(error.message, 'Failed to create new KafkaAdminClient');
        assert.ok(error.cause instanceof ConfigError, String(error.cause));
        assert.equal(error.cause.message, 'No resolvable bootstrap urls given in bootstrap.servers');
        return true;
      },
    );
    const started = Date.now();
    await assert.rejects(waitForKafka(configs, 2000), KafkaError);
    assert.ok(Date.now() - started >= 2000, 'it kept trying up to the limit');
  },
  TIMEOUT,
);
