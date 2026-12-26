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

// Failure: the application has a wrong password or lacks permissions. Its
// polls reject with an error that says which, within seconds, never hanging,
// and close() returns promptly. Without READ on the group the error is fatal
// to the consumer, as in Java, so the application makes a new one once
// granted; without READ on the topic the consumer stays usable and reads once
// granted. Runs against the SASL test server (`make test-integration-sasl`).

const assert = require('node:assert/strict');

const {
  GroupAuthorizationError,
  SaslAuthenticationError,
  TopicAuthorizationError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { CloseOptions } = require('@confluentinc/kafka-javascript/consumer');
const { HAS_TEST_SERVER, withTestServer } = require('../_test_server');
const { certPath } = require('./_security');
const { TIMEOUT, appConfigs, freshName, newTopic, produce, stringConsumer, useCaseTests } = require('./_use_cases');

useCaseTests('auth');
const SASL_SSL = process.env.KAFKA_SASL_SSL_BOOTSTRAP_SERVERS;
const ADMIN = process.env.KAFKA_SASL_ADMIN_BOOTSTRAP_SERVERS;
const SKIP =
  SASL_SSL && ADMIN && process.env.KAFKA_SECURITY_DIR
    ? false
    : 'KAFKA_SASL_SSL_BOOTSTRAP_SERVERS, KAFKA_SASL_ADMIN_BOOTSTRAP_SERVERS or KAFKA_SECURITY_DIR is not set: no SASL broker';
if (SKIP) console.log(`skipping the auth use-case tests: ${SKIP}`);
const SKIP_ACLS = SKIP || (HAS_TEST_SERVER ? false : 'KAFKA_TEST_SERVER_ADDRESS is not set: no test server to run AclCommand');
if (SKIP_ACLS && !SKIP) console.log(`skipping the permissions use-case test: ${SKIP_ACLS}`);

/** How soon a refused poll has to reject. */
const ERROR_WITHIN_MS = 15000;

/**
 * SASL/PLAIN over SASL_SSL as `username` with `password`.
 *
 * @param {string} username
 * @param {string} password
 * @returns {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs}
 */
function plain(username, password) {
  return {
    'bootstrap.servers': /** @type {string} */ (SASL_SSL),
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.jaas.config': `org.apache.kafka.common.security.plain.PlainLoginModule required username="${username}" password="${password}";`,
    'ssl.truststore.location': certPath('ca.pem'),
  };
}

/**
 * Gives alice `operation` on `resource` through Kafka's AclCommand, over the
 * PLAINTEXT listener (ANONYMOUS, a super user), and waits until the broker
 * lists it.
 *
 * @param {string} operation
 * @param {string[]} resource
 */
async function allowAlice(operation, resource) {
  /** @param {string[]} args */
  const acls = async (args) => {
    const run = await withTestServer((server) =>
      server.runTool('org.apache.kafka.tools.AclCommand', ['--bootstrap-server', /** @type {string} */ (ADMIN), ...args]),
    );
    assert.equal(run.exit_code, 0, `AclCommand ${args.join(' ')}: ${run.stderr}`);
    return String(run.stdout);
  };
  await acls(['--add', '--allow-principal', 'User:alice', '--operation', operation, ...resource]);
  const listed = `principal=User:alice, host=*, operation=${operation.toUpperCase()},`;
  const deadline = Date.now() + 30000;
  while (!(await acls(['--list', ...resource])).includes(listed)) {
    assert.ok(Date.now() < deadline, `the broker does not list alice's ${operation} ACL`);
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
}

/**
 * Polls until a poll rejects, within ERROR_WITHIN_MS, and returns the error.
 *
 * @param {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} consumer
 * @returns {Promise<unknown>}
 */
async function nextFailure(consumer) {
  const deadline = Date.now() + ERROR_WITHIN_MS;
  for (;;) {
    assert.ok(Date.now() < deadline, `no poll rejected within ${ERROR_WITHIN_MS / 1000} s`);
    /** @type {number} */
    let count;
    try {
      count = (await consumer.poll(500)).count();
    } catch (e) {
      return e;
    }
    assert.equal(count, 0, 'a record came back');
  }
}

/**
 * Closes `consumer` with a 5 s timeout and checks that it took less than 6 s.
 *
 * @param {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} consumer
 */
async function closePromptly(consumer) {
  const closing = Date.now();
  await consumer.close({ option: CloseOptions.timeout({ timeout: 5000 }) });
  assert.ok(Date.now() - closing < 6000, `close() took ${Date.now() - closing} ms`);
}

(SKIP ? test.skip : test)(
  'a wrong password: polls reject with SaslAuthenticationError within seconds, again when the application retries, and close() returns promptly',
  async () => {
    const topic = await newTopic('orders');
    const consumer = stringConsumer(appConfigs(freshName('group'), plain('alice', 'not-her-password')));
    await consumer.subscribe([topic]);
    for (let attempt = 0; attempt < 2; attempt++) {
      const failure = await nextFailure(consumer);
      assert.ok(failure instanceof SaslAuthenticationError, String(failure));
      assert.equal(failure.message, 'Authentication failed: Invalid username or password');
    }
    await closePromptly(consumer);
  },
  TIMEOUT,
);

(SKIP_ACLS ? test.skip : test)(
  'missing permissions: GroupAuthorizationError, fatal to that consumer, then with READ on the group TopicAuthorizationError on a new one, which reads once READ on the topic is granted',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, [{ value: 'order-0' }]);
    const group = freshName('group');
    await allowAlice('Describe', ['--topic', topic]);
    const configs = appConfigs(group, plain('alice', 'alice-secret'));

    const denied = stringConsumer(configs);
    await denied.subscribe([topic]);
    const groupFailure = await nextFailure(denied);
    assert.ok(groupFailure instanceof GroupAuthorizationError, String(groupFailure));
    assert.equal(groupFailure.message, `Not authorized to access group: ${group}`);
    await closePromptly(denied);

    await allowAlice('Read', ['--group', group]);
    const consumer = stringConsumer(configs);
    await consumer.subscribe([topic]);
    const topicFailure = await nextFailure(consumer);
    assert.ok(topicFailure instanceof TopicAuthorizationError, String(topicFailure));
    assert.equal(topicFailure.message, `Not authorized to access topics: [${topic}]`);

    // The application logs the error and polls on; it reads once granted.
    await allowAlice('Read', ['--topic', topic]);
    /** @type {string[]} */
    const read = [];
    const deadline = Date.now() + 30000;
    while (read.length === 0) {
      assert.ok(Date.now() < deadline, 'no record within 30 s of the grant');
      try {
        for (const record of await consumer.poll(500)) read.push(String(record.value));
      } catch (e) {
        // A fetch racing the grant's propagation is still refused.
        assert.ok(e instanceof TopicAuthorizationError, String(e));
      }
    }
    assert.deepEqual(read, ['order-0']);
    await closePromptly(consumer);
  },
  TIMEOUT,
);
