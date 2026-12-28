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

// Use case: a Node service joins Java services on a cluster with SASL over
// TLS, such as Confluent Cloud, and reuses their client.properties file, laid
// out as Confluent Cloud gives it for Java clients. The service reads the
// file as it is and hands its producer every line, as strings: numbers as
// text, the JAAS line with single quotes, and lines that are not the
// producer's at all (a consumer's session.timeout.ms, Schema Registry's
// schema.registry.url and basic.auth.*). The producer takes them all and
// ignores the keys it does not use, as Java's producer does; its records
// land, beside the one Java's console producer writes with the same file
// (--command-config). A consumer made from the same file needs two changes,
// as Java's consumer under the consumer group protocol does
// (consumer_fail_config_mistakes): group.protocol=consumer added, and the
// session.timeout.ms line taken out, since the brokers set that timeout. The
// file here points at the SASL test server (make test-integration-sasl), with
// the brokers' own CA, which Confluent Cloud's certificates do not need.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const { ConfigError } = require('@confluentinc/kafka-javascript/common/config');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { HAS_TEST_SERVER, withTestServer } = require('../_test_server');
const { certPath } = require('./_security');
const {
  TIMEOUT,
  freshName,
  newTopic,
  pollUntil,
  produce,
  readPartition,
  stringConsumer,
  stringProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').ProducerConfigs} ProducerConfigs */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} ConsumerConfigs */

useCaseTests('Java client.properties');
const SASL_SSL = process.env.KAFKA_SASL_SSL_BOOTSTRAP_SERVERS;
const SKIP =
  SASL_SSL && process.env.KAFKA_SASL_ADMIN_BOOTSTRAP_SERVERS && process.env.KAFKA_SECURITY_DIR
    ? false
    : 'KAFKA_SASL_SSL_BOOTSTRAP_SERVERS, KAFKA_SASL_ADMIN_BOOTSTRAP_SERVERS or KAFKA_SECURITY_DIR is not set: no SASL broker';
if (SKIP) console.log(`skipping the Java client.properties use-case tests: ${SKIP}`);
const SKIP_TOOLS = SKIP || (HAS_TEST_SERVER ? false : 'KAFKA_TEST_SERVER_ADDRESS is not set: no test server to run ConsoleProducer');
if (SKIP_TOOLS && !SKIP) console.log(`skipping the Java client.properties use-case test that runs Java's console producer: ${SKIP_TOOLS}`);

/** The Java services' client.properties, with the test's SASL listener and user. */
function clientProperties() {
  return `# Required connection configs for Kafka producer, consumer, and admin
bootstrap.servers=${SASL_SSL}
security.protocol=SASL_SSL
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='admin' password='admin-secret';
sasl.mechanism=PLAIN
# The test brokers' CA (Confluent Cloud's certificates need no trust store)
ssl.truststore.location=${certPath('ca.pem')}
ssl.truststore.type=PEM
# Required for correctness in Apache Kafka clients prior to 2.6
client.dns.lookup=use_all_dns_ips

# Best practice for higher availability in Apache Kafka clients prior to 3.0
session.timeout.ms=45000

# Best practice for Kafka producer to prevent data loss
acks=all

# Required connection configs for Confluent Cloud Schema Registry
schema.registry.url=https://psrc-example.us-east-2.aws.confluent.cloud
basic.auth.credentials.source=USER_INFO
basic.auth.user.info=SR_API_KEY:SR_API_SECRET
`;
}

/**
 * The keys and values of a Java properties file, as java.util.Properties
 * reads a file without escapes or continued lines: `#` and `!` start a
 * comment, and the first `=` or `:` ends the key.
 *
 * @param {string} text
 * @returns {Record<string, string>}
 */
function readProperties(text) {
  /** @type {Record<string, string>} */
  const properties = {};
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (line === '' || line.startsWith('#') || line.startsWith('!')) continue;
    const at = line.search(/[=:]/);
    properties[line.slice(0, at).trim()] = line.slice(at + 1).trim();
  }
  return properties;
}

/** The file, written where the service would keep it; its path. */
function writeFile() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'js-it-client-properties-'));
  const file = path.join(dir, 'client.properties');
  fs.writeFileSync(file, clientProperties());
  return file;
}

(SKIP_TOOLS ? test.skip : test)(
  "the producer takes the file as it is, every value a string, the consumer's and Schema Registry's lines included: its records land, beside a record Java's console producer wrote with the same file",
  () =>
    withTestServer(async (server) => {
      const topic = await newTopic('shared-properties');
      const file = writeFile();
      const properties = readProperties(fs.readFileSync(file, 'utf8'));
      assert.equal(properties['session.timeout.ms'], '45000', 'every value is a string');
      const producer = stringProducer(/** @type {ProducerConfigs} */ (properties));
      for (let i = 0; i < 3; i++) await (await producer.send(new ProducerRecord({ topic, key: `order-${i}`, value: `node:${i}` }))).get();
      await producer.close();

      const java = await server.runTool(
        'org.apache.kafka.tools.ConsoleProducer',
        ['--bootstrap-server', /** @type {string} */ (SASL_SSL), '--topic', topic, '--command-config', file],
        { stdin: Buffer.from('java:0\n') },
      );
      assert.equal(java.exit_code, 0, `ConsoleProducer: ${java.stderr.toString()}`);
      assert.deepEqual(
        (await readPartition(topic)).map((record) => record.value),
        ['node:0', 'node:1', 'node:2', 'java:0'],
      );
    }),
  TIMEOUT,
);

(SKIP ? test.skip : test)(
  "a consumer from the same file: as it is, the constructor refuses session.timeout.ms, as Java's consumer under the consumer group protocol does; without that line it reads",
  async () => {
    const topic = await newTopic('shared-properties');
    await produce(topic, [
      { key: 'order-0', value: 'node:0' },
      { key: 'order-1', value: 'node:1' },
    ]);
    const properties = readProperties(clientProperties());
    const group = freshName('properties-reader');
    /** @type {ConsumerConfigs} */
    const ours = { 'group.id': group, 'group.protocol': 'consumer', 'auto.offset.reset': 'earliest' };
    assert.throws(
      () => stringConsumer({ ...properties, ...ours }),
      (e) => e instanceof ConfigError && e.message === 'session.timeout.ms cannot be set when group.protocol=CONSUMER',
    );
    const { 'session.timeout.ms': _dropped, ...rest } = properties;
    const consumer = stringConsumer({ ...rest, ...ours });
    await consumer.subscribe([topic]);
    /** @type {string[]} */
    const seen = [];
    await pollUntil(
      consumer,
      () => seen.length === 2,
      (record) => void seen.push(String(record.value)),
      'both records',
    );
    assert.deepEqual(seen, ['node:0', 'node:1']);
    await consumer.close();
  },
  TIMEOUT,
);
