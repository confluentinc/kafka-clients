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

// Failure: the application lacks a permission, or has the wrong password. On
// a cluster with ACLs, the application's user may write to its own topic;
// a new feature also writes to another team's topic, which the user may only
// read (DESCRIBE, no WRITE), and to a topic the user has no access to at all.
// Each record to those two fails with TopicAuthorizationError naming the
// topic, through its callback and future, at once; the records to its own
// topic, from the same producer, land as before: the error is not fatal to
// the producer. With a wrong password, the first record fails with
// SaslAuthenticationError within a moment, not after max.block.ms, and
// close() returns at once. The cluster is the test's own, with SASL/PLAIN
// users and the StandardAuthorizer.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { SaslAuthenticationError, TopicAuthorizationError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { withTestServer } = require('../_test_server');
const { SKIP, SKIP_CLUSTER, TIMEOUT, newTopic, readPartition, sleep, stringProducer, useCaseTests, withCluster } = require('./_use_cases');

/** @typedef {import('./_use_cases').OwnCluster} OwnCluster */
/** @typedef {import('@confluentinc/kafka-javascript/producer').ProducerConfigs} ProducerConfigs */

useCaseTests('not authorized');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the not authorized use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const USER = 'app';
const PASSWORD = 'app-secret';
const SERVER_PROPERTIES = {
  'listener.name.sasl_plaintext.plain.sasl.jaas.config': `org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret" user_admin="admin-secret" user_${USER}="${PASSWORD}";`,
  'authorizer.class.name': 'org.apache.kafka.metadata.authorizer.StandardAuthorizer',
  // The brokers and the tests' admin requests, over PLAINTEXT, are ANONYMOUS.
  'super.users': 'User:admin;User:ANONYMOUS',
};

/**
 * The application's producer keys: USER signing in with `password`.
 *
 * @param {OwnCluster} cluster
 * @param {string} password
 * @returns {ProducerConfigs}
 */
function signIn(cluster, password) {
  return {
    'bootstrap.servers': cluster.listeners('SASL_PLAINTEXT'),
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanism': 'PLAIN',
    'sasl.jaas.config': `org.apache.kafka.common.security.plain.PlainLoginModule required username="${USER}" password="${password}";`,
  };
}

/**
 * Lets USER do `operations` on `topic`, with Kafka's AclCommand, and waits
 * until the brokers list each grant.
 *
 * @param {OwnCluster} cluster
 * @param {string} topic
 * @param {string[]} operations
 */
async function allow(cluster, topic, operations) {
  /** @param {string[]} args */
  const acls = (args) =>
    withTestServer(async (server) => {
      const run = await server.runTool('org.apache.kafka.tools.AclCommand', ['--bootstrap-server', cluster.bootstrap, ...args]);
      assert.equal(run.exit_code, 0, `AclCommand ${args.join(' ')}: ${run.stderr.toString()}`);
      return run.stdout.toString();
    });
  await acls([
    '--add',
    '--allow-principal',
    `User:${USER}`,
    ...operations.flatMap((operation) => ['--operation', operation]),
    '--topic',
    topic,
  ]);
  const deadline = Date.now() + 30000;
  for (;;) {
    const listed = await acls(['--list', '--topic', topic]);
    if (operations.every((operation) => listed.includes(`principal=User:${USER}, host=*, operation=${operation.toUpperCase()},`))) return;
    assert.ok(Date.now() < deadline, `the brokers do not list the grants on ${topic}: ${listed}`);
    await sleep(500);
  }
}

it(
  "records to a topic the user may only read, or not touch, fail with TopicAuthorizationError naming it; the same producer's records to the user's own topic land",
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const own = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      const readOnly = await newTopic('payments', 1, { bootstrap: cluster.bootstrap });
      const noAccess = await newTopic('payroll', 1, { bootstrap: cluster.bootstrap });
      await allow(cluster, own, ['Write', 'Describe']);
      await allow(cluster, readOnly, ['Describe']);

      const producer = stringProducer({ ...signIn(cluster, PASSWORD), 'max.block.ms': 10000 });
      /** @type {{ topic: string, value: string, exception: Error | null }[]} */
      const outcomes = [];
      /** @param {string} topic @param {string} value */
      const send = (topic, value) =>
        producer.send({
          record: new ProducerRecord({ topic, key: value, value }),
          callback: ({ exception }) => void outcomes.push({ topic, value, exception }),
        });
      const futures = [];
      for (let i = 0; i < 5; i++) {
        futures.push(await send(own, `order-${i}`), await send(readOnly, `payment-${i}`), await send(noAccess, `salary-${i}`));
      }
      await producer.flush();
      await Promise.allSettled(futures.map((future) => future.get()));

      for (const { topic, value, exception } of outcomes) {
        if (topic === own) {
          assert.equal(exception, null, `${value}: ${String(exception)}`);
          continue;
        }
        assert.ok(exception instanceof TopicAuthorizationError, `${value}: ${String(exception)}`);
        assert.equal(exception.message, `Not authorized to access topics: [${topic}]`);
      }
      assert.equal(outcomes.length, 15, 'each record has its outcome once');
      const [, denied] = futures;
      await assert.rejects(denied.get(), (e) => e instanceof ExecutionError && e.cause instanceof TopicAuthorizationError);

      // The producer still works for its own topic.
      await (await send(own, 'order-5')).get();
      await producer.close();
      assert.deepEqual(
        (await readPartition(own, 0, cluster.bootstrap)).map(({ value }) => value),
        ['order-0', 'order-1', 'order-2', 'order-3', 'order-4', 'order-5'],
      );
      assert.deepEqual(await readPartition(readOnly, 0, cluster.bootstrap), []);
      assert.deepEqual(await readPartition(noAccess, 0, cluster.bootstrap), []);
    }),
  TIMEOUT,
);

it(
  'a wrong password: the first record fails with SaslAuthenticationError within a moment, not after max.block.ms, and close() returns at once',
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      await allow(cluster, topic, ['Write', 'Describe']);
      const producer = stringProducer({ ...signIn(cluster, 'wrong-secret'), 'max.block.ms': 30000 });
      const started = Date.now();
      const future = await producer.send(new ProducerRecord({ topic, key: 'order-1', value: 'created' }));
      /** @type {unknown} */
      let failure;
      await assert.rejects(future.get(), (e) => {
        assert.ok(e instanceof ExecutionError, String(e));
        failure = e.cause;
        return true;
      });
      const failedAfter = Date.now() - started;
      assert.ok(failure instanceof SaslAuthenticationError, String(failure));
      assert.equal(failure.message, 'Authentication failed: Invalid username or password');
      assert.ok(failedAfter < 10000, `the record failed after ${failedAfter} ms`);

      const closing = Date.now();
      await producer.close();
      const closedAfter = Date.now() - closing;
      assert.ok(closedAfter < 5000, `close() took ${closedAfter} ms`);
      assert.deepEqual(await readPartition(topic, 0, cluster.bootstrap), []);
    }),
  TIMEOUT,
);
