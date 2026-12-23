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

// The admin client over SSL and mTLS, as ssl.test.js checks the producer:
// runs only when the SSL broker's variables are set (`make -C javascript
// test-integration-ssl` starts the brokers and writes the certificates). The
// broker's certificate is valid for 127.0.0.1 only, so a connection to
// localhost is a hostname mismatch.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { Admin, DescribeClusterOptions, NewTopic } = require('@confluentinc/kafka-javascript/admin');
const {
  AuthenticationError,
  SslAuthenticationError,
  UnknownTopicOrPartitionError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { certPath, freshTopic, pem } = require('./_security');

/** @typedef {import('@confluentinc/kafka-javascript/admin').AdminClientConfigs} AdminClientConfigs */

const SSL = process.env.KAFKA_SSL_BOOTSTRAP_SERVERS;
const MTLS = process.env.KAFKA_MTLS_BOOTSTRAP_SERVERS;
const PLAINTEXT = process.env.KAFKA_SSL_PLAINTEXT_BOOTSTRAP_SERVERS;
const SKIP =
  SSL && MTLS && PLAINTEXT && process.env.KAFKA_SECURITY_DIR
    ? false
    : 'KAFKA_SSL_BOOTSTRAP_SERVERS, KAFKA_MTLS_BOOTSTRAP_SERVERS, KAFKA_SSL_PLAINTEXT_BOOTSTRAP_SERVERS or KAFKA_SECURITY_DIR is not set: no SSL broker';
if (SKIP) console.log(`skipping the admin SSL integration tests: ${SKIP}`);

// Strings in every test that runs: the tests are skipped when one is unset.
const ssl = /** @type {string} */ (SSL);
const mtls = /** @type {string} */ (MTLS);

/**
 * The bootstrap address of `bootstrap` with its host replaced by localhost,
 * a name the broker's certificate does not have.
 *
 * @param {string} bootstrap
 */
function byName(bootstrap) {
  return `localhost:${bootstrap.split(':').pop()}`;
}

/**
 * A future's value, retried while the broker answers that the topic is not
 * known yet: the controller creates a topic before the broker's metadata has it.
 *
 * @template T
 * @param {() => import('@confluentinc/kafka-javascript/common').KafkaFuture<T>} call
 * @returns {Promise<T>}
 */
async function retryUnknown(call) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await call().get();
    } catch (error) {
      const cause = /** @type {{ cause?: unknown }} */ (error).cause;
      if (attempt >= 20 || !(cause instanceof UnknownTopicOrPartitionError)) throw error;
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }
}

/**
 * Creates a topic, describes it and the cluster, and deletes it, over an
 * admin client of `configs`, which it closes.
 *
 * @param {AdminClientConfigs} configs - the admin client's configuration
 * @param {string} what - names the topic
 */
async function adminRoundTrip(configs, what) {
  const admin = Admin.create(configs);
  const topic = freshTopic(`admin-${what}`);
  try {
    const cluster = admin.describeCluster();
    assert.ok((await cluster.nodes().get()).length > 0);
    assert.equal(typeof (await cluster.clusterId().get()), 'string');
    await admin
      .createTopics([new NewTopic({ name: topic, numPartitions: 1, replicationFactor: 1 })])
      .all()
      .get();
    // A Result of topic names has allTopicNames().
    const byName = () =>
      /** @type {NonNullable<ReturnType<ReturnType<typeof admin.describeTopics>['allTopicNames']>>} */ (
        admin.describeTopics([topic]).allTopicNames()
      );
    const description = (await retryUnknown(byName)).get(topic);
    assert.equal(description?.name, topic);
    assert.equal(description?.partitions.length, 1);
    await admin.deleteTopics([topic]).all().get();
  } finally {
    await admin.close();
  }
}

/**
 * The failure of describeCluster over an admin client of `configs`, which it
 * closes: Java's KafkaAdminClient fails the call with the handshake's
 * SslAuthenticationException.
 *
 * @param {AdminClientConfigs} configs - the admin client's configuration
 * @returns {Promise<unknown>} the failure, the cause of get()'s ExecutionError
 */
async function describeClusterFailure(configs) {
  const admin = Admin.create({ 'default.api.timeout.ms': 30000, ...configs });
  try {
    const failed = await admin
      .describeCluster(new DescribeClusterOptions({ timeoutMs: 30000 }))
      .nodes()
      .get()
      .then(
        () => null,
        (/** @type {unknown} */ error) => error,
      );
    assert.ok(failed instanceof ExecutionError, String(failed));
    return failed.cause;
  } finally {
    await admin.close({ timeout: 0 });
  }
}

(SKIP ? test.skip : test)(
  'the admin client over SSL with a truststore file: describeCluster, createTopics, describeTopics, deleteTopics',
  async () => {
    await adminRoundTrip(
      { 'bootstrap.servers': ssl, 'security.protocol': 'SSL', 'ssl.truststore.location': certPath('ca.pem') },
      'ssl-file',
    );
  },
  120000,
);

(SKIP ? test.skip : test)(
  'the admin client over SSL with inline truststore certificates',
  async () => {
    await adminRoundTrip(
      { 'bootstrap.servers': ssl, 'security.protocol': 'SSL', 'ssl.truststore.type': 'PEM', 'ssl.truststore.certificates': pem('ca.pem') },
      'ssl-inline',
    );
  },
  120000,
);

(SKIP ? test.skip : test)(
  'the admin client over mTLS with a PEM keystore file',
  async () => {
    await adminRoundTrip(
      {
        'bootstrap.servers': mtls,
        'security.protocol': 'SSL',
        'ssl.truststore.location': certPath('ca.pem'),
        'ssl.keystore.type': 'PEM',
        'ssl.keystore.location': certPath('client-keystore.pem'),
      },
      'mtls-file',
    );
  },
  120000,
);

(SKIP ? test.skip : test)(
  'the admin client over mTLS with an inline certificate chain and key',
  async () => {
    await adminRoundTrip(
      {
        'bootstrap.servers': mtls,
        'security.protocol': 'SSL',
        'ssl.truststore.type': 'PEM',
        'ssl.truststore.certificates': pem('ca.pem'),
        'ssl.keystore.type': 'PEM',
        'ssl.keystore.certificate.chain': pem('client.pem'),
        'ssl.keystore.key': pem('client.key'),
      },
      'mtls-inline',
    );
  },
  120000,
);

// Java's SslTransportLayer#handshakeFailure turns the handshake's
// SSLHandshakeException into SslAuthenticationException("SSL handshake
// failed"), which KafkaAdminClient's AdminMetadataManager#updateFailed keeps as
// a fatal metadata error and fails the pending calls with.
(SKIP ? test.skip : test)(
  "a certificate from a CA the truststore does not hold fails the call with SslAuthenticationError('SSL handshake failed')",
  async () => {
    const failure = await describeClusterFailure({
      'bootstrap.servers': ssl,
      'security.protocol': 'SSL',
      'ssl.truststore.location': certPath('untrusted-ca.pem'),
    });
    assert.equal(/** @type {Error} */ (failure).constructor, SslAuthenticationError, String(failure));
    assert.ok(failure instanceof AuthenticationError);
    assert.equal(failure.message, 'SSL handshake failed');
  },
  120000,
);

(SKIP ? test.skip : test)(
  "a host the broker's certificate does not name fails the call with SslAuthenticationError under 'https'",
  async () => {
    const failure = await describeClusterFailure({
      'bootstrap.servers': byName(ssl),
      'security.protocol': 'SSL',
      'ssl.truststore.location': certPath('ca.pem'),
      'ssl.endpoint.identification.algorithm': 'https',
    });
    assert.equal(/** @type {Error} */ (failure).constructor, SslAuthenticationError, String(failure));
    assert.equal(/** @type {Error} */ (failure).message, 'SSL handshake failed');
  },
  120000,
);

// With ssl.endpoint.identification.algorithm empty, Java's
// DefaultSslEngineFactory#createSslEngine sets no endpoint identification, so
// the certificate's chain is checked and its names are not.
(SKIP ? test.skip : test)(
  "a host the broker's certificate does not name connects when ssl.endpoint.identification.algorithm is ''",
  async () => {
    await adminRoundTrip(
      {
        'bootstrap.servers': byName(ssl),
        'security.protocol': 'SSL',
        'ssl.truststore.location': certPath('ca.pem'),
        'ssl.endpoint.identification.algorithm': '',
      },
      'ssl-no-hostname',
    );
  },
  120000,
);
