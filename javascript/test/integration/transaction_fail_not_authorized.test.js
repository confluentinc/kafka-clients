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

// Failure: an exactly-once application goes live on a cluster with ACLs,
// and the request for its permissions missed one. Without any permission on
// its transactional.id, the lookup of its transaction coordinator is refused
// and initTransactions() fails with TransactionalIdAuthorizationError, fatal
// to the producer, as in Java: its next initTransactions() fails with Java's
// "error state" KafkaError, and once the operator grants the permissions a
// new producer starts. With DESCRIBE but not WRITE on it, initTransactions()
// fails with the same error, but, as in Java, the producer goes back to its
// uninitialized state, and once WRITE is granted the same producer's
// initTransactions() succeeds. Without WRITE on its output topic, each send
// fails with TopicAuthorizationError, which the transaction cannot commit:
// commitTransaction() rejects with that error, or, when the sends had failed
// before it began, with Java's "error state" KafkaError caused by it, as
// Java's does; abortTransaction() succeeds, and once WRITE is granted the
// batch, read again, commits once. The cluster is the test's own, with
// SASL/PLAIN users and the StandardAuthorizer; each grant runs Kafka's
// AclCommand twice, about 5 s a run, hence the longer timeout.

const assert = require('node:assert/strict');

const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { TopicAuthorizationError, TransactionalIdAuthorizationError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { withTestServer } = require('../_test_server');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  sleep,
  stringConsumer,
  transactionalProducer,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('./_use_cases').OwnCluster} OwnCluster */

useCaseTests('transactions not authorized');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the transactions not authorized use-case tests: ${SKIP_CLUSTER}`);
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
 * The application's keys: USER signing in.
 *
 * @param {OwnCluster} cluster
 */
function signIn(cluster) {
  return /** @type {const} */ ({
    'bootstrap.servers': cluster.listeners('SASL_PLAINTEXT'),
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanism': 'PLAIN',
    'sasl.jaas.config': `org.apache.kafka.common.security.plain.PlainLoginModule required username="${USER}" password="${PASSWORD}";`,
  });
}

/**
 * Lets USER do `operations` on the resource `resource` names, such as
 * `['--topic', name]`, with Kafka's AclCommand, and waits until the brokers
 * list each grant.
 *
 * @param {OwnCluster} cluster
 * @param {string[]} resource
 * @param {string[]} operations
 */
async function allow(cluster, resource, operations) {
  /** @param {string[]} args */
  const acls = (args) =>
    withTestServer(async (server) => {
      const run = await server.runTool('org.apache.kafka.tools.AclCommand', ['--bootstrap-server', cluster.bootstrap, ...args]);
      assert.equal(run.exit_code, 0, `AclCommand ${args.join(' ')}: ${run.stderr.toString()}`);
      return run.stdout.toString();
    });
  await acls(['--add', '--allow-principal', `User:${USER}`, ...operations.flatMap((operation) => ['--operation', operation]), ...resource]);
  const deadline = Date.now() + 30000;
  for (;;) {
    const listed = await acls(['--list', ...resource]);
    if (operations.every((operation) => listed.includes(`principal=User:${USER}, host=*, operation=${operation.toUpperCase()},`))) return;
    assert.ok(Date.now() < deadline, `the brokers do not list the grants on ${resource.join(' ')}: ${listed}`);
    await sleep(500);
  }
}

/**
 * The application's topics and group, with five orders in its input, and
 * the permissions on them granted, but WRITE on the output when `noWrite`.
 *
 * @param {OwnCluster} cluster
 * @param {{ noWrite?: boolean }} [options]
 */
async function setUp(cluster, { noWrite = false } = {}) {
  const input = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
  const output = await newTopic('invoices', 1, { bootstrap: cluster.bootstrap });
  await produce(input, values('order', 5), cluster.configs);
  const group = freshName('billing');
  await allow(cluster, ['--topic', input], ['Read', 'Describe']);
  await allow(cluster, ['--group', group], ['Read']);
  await allow(cluster, ['--topic', output], noWrite ? ['Describe'] : ['Write', 'Describe']);
  const consumer = stringConsumer({ ...cluster.appConfigs(group, { 'isolation.level': 'read_committed' }), ...signIn(cluster) });
  return { input, output, consumer };
}

/**
 * The application's transactional producer, as USER.
 *
 * @param {OwnCluster} cluster
 * @param {string} transactionalId
 */
function appProducer(cluster, transactionalId) {
  return transactionalProducer({ ...signIn(cluster), 'transactional.id': transactionalId, 'max.block.ms': 10000 });
}

/**
 * Transforms the next batch of `consumer`'s orders into invoices in a
 * transaction of `producer`'s, with the batch's offsets.
 *
 * @param {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} consumer
 * @param {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} producer
 * @param {string} output
 */
async function invoiceBatch(consumer, producer, output) {
  const batch = await nextBatch(consumer);
  await producer.beginTransaction();
  for (const record of batch)
    await producer.send(new ProducerRecord({ topic: output, partition: 0, key: null, value: `invoice for ${record.value}` }));
  await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
  await producer.commitTransaction();
}

const DENIED = { constructor: TransactionalIdAuthorizationError, message: 'Transactional Id authorization failed.' };

it(
  'no permission on the transactional.id: initTransactions() fails with TransactionalIdAuthorizationError, fatal to the producer, and after the grant a new producer starts; with DESCRIBE but no WRITE the same error, after which the same producer starts once WRITE is granted',
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const { input, output, consumer } = await setUp(cluster);
      const unknownId = freshName('billing');
      const first = appProducer(cluster, unknownId);
      const describeOnlyId = freshName('billing');
      await allow(cluster, ['--transactional-id', describeOnlyId], ['Describe']);
      const same = appProducer(cluster, describeOnlyId);
      /** @type {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string> | null} */
      let second = null;
      try {
        // No permission at all: the coordinator lookup is refused.
        await assert.rejects(first.initTransactions(), DENIED);
        await allow(cluster, ['--transactional-id', unknownId], ['Write', 'Describe']);
        await assert.rejects(first.initTransactions(), (/** @type {unknown} */ e) => {
          assert.ok(e instanceof KafkaError, String(e));
          assert.equal(e.message, 'Cannot execute transactional method because we are in an error state');
          assert.ok(e.cause instanceof TransactionalIdAuthorizationError, String(e.cause));
          return true;
        });
        second = appProducer(cluster, unknownId);
        await second.initTransactions();

        // DESCRIBE alone: the coordinator is found, InitProducerId refused.
        await assert.rejects(same.initTransactions(), DENIED);
        await allow(cluster, ['--transactional-id', describeOnlyId], ['Write']);
        await same.initTransactions();

        await consumer.subscribe([input]);
        await invoiceBatch(consumer, same, output);
      } finally {
        await consumer.close();
        await first.close();
        await second?.close();
        await same.close();
      }
      assert.deepEqual(
        (await readTopic(output, 'read_committed', 5, cluster.appConfigs)).map((record) => record.value),
        values('order', 5).map((record) => `invoice for ${record.value}`),
      );
    }),
  2 * TIMEOUT,
);

it(
  "no WRITE on the output topic: the sends fail with TopicAuthorizationError, commitTransaction() rejects with it, or with Java's error-state KafkaError caused by it, abortTransaction() succeeds, and once WRITE is granted the batch commits once",
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const { input, output, consumer } = await setUp(cluster, { noWrite: true });
      const transactionalId = freshName('billing');
      await allow(cluster, ['--transactional-id', transactionalId], ['Write', 'Describe']);
      const producer = appProducer(cluster, transactionalId);
      /** @type {(Error | null)[]} */
      const outcomes = [];
      try {
        await producer.initTransactions();
        await consumer.subscribe([input]);
        const batch = await nextBatch(consumer);
        await producer.beginTransaction();
        for (const record of batch) {
          await producer.send({
            record: new ProducerRecord({ topic: output, partition: 0, key: null, value: `invoice for ${record.value}` }),
            callback: ({ exception }) => void outcomes.push(exception),
          });
        }
        await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
        await assert.rejects(producer.commitTransaction(), (/** @type {unknown} */ e) => {
          const denied =
            e instanceof KafkaError && e.message === 'Cannot execute transactional method because we are in an error state' ? e.cause : e;
          assert.ok(denied instanceof TopicAuthorizationError, String(e));
          assert.equal(denied.message, `Not authorized to access topics: [${output}]`);
          return true;
        });
        await producer.abortTransaction();
        assert.equal(outcomes.length, batch.count());
        for (const exception of outcomes) assert.ok(exception instanceof TopicAuthorizationError, String(exception));

        await allow(cluster, ['--topic', output], ['Write']);
        const [partition] = batch.partitions();
        const first = batch.records(partition)[0];
        assert.ok(partition && first);
        await consumer.seek({ partition, offset: first.offset });
        await invoiceBatch(consumer, producer, output);
      } finally {
        await consumer.close();
        await producer.close();
      }
      assert.deepEqual(
        (await readTopic(output, 'read_committed', 5, cluster.appConfigs)).map((record) => record.value),
        values('order', 5).map((record) => `invoice for ${record.value}`),
      );
    }),
  2 * TIMEOUT,
);
