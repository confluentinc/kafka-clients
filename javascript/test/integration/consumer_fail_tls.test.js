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

// Failure: the application's TLS settings do not match the cluster's. The
// common mistakes, each against a cluster of the test's own whose brokers
// have a certificate for localhost and 127.0.0.1 from a CA of their own:
//
// - no trust store for that CA: each poll while the client reconnects fails
//   with SslAuthenticationError "SSL handshake failed", as Java's polls do;
// - security.protocol left at PLAINTEXT against the TLS port: nothing fails,
//   as in Java; polls return nothing, and a call that waits for the broker
//   times out;
// - a listener that wants a client certificate, and the application has
//   none: SslAuthenticationError, as in Java;
// - a trust store in Java's JKS or PKCS12 format: this client reads PEM
//   alone, so the constructor fails and says how to convert. A JKS file with
//   the type left out, Java's default, fails as a file without certificates,
//   since this client's default type is PEM.
//
// With the CA as PEM, inline or in a file, the application reads.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { ConfigError } = require('@confluentinc/kafka-javascript/common/config');
const { SslAuthenticationError, TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} ConsumerConfigs */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} StringConsumer */

const offline = useCaseTests('TLS');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the TLS use-case tests that need a cluster of their own: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/**
 * The configs of a TLS consumer of `group`; `extra` adds the trust store, or
 * replaces keys.
 *
 * @param {string} bootstrap
 * @param {string} group
 * @param {ConsumerConfigs} [extra]
 * @returns {ConsumerConfigs}
 */
function tlsConfigs(bootstrap, group, extra = {}) {
  return {
    'bootstrap.servers': bootstrap,
    'group.protocol': 'consumer',
    'group.id': group,
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': false,
    'security.protocol': 'SSL',
    ...extra,
  };
}

/**
 * Polls `consumer` for `ms`, collecting the errors the polls throw; fails if
 * a poll returns records.
 *
 * @param {StringConsumer} consumer
 * @param {number} ms
 * @returns {Promise<unknown[]>}
 */
async function pollFailures(consumer, ms) {
  /** @type {unknown[]} */
  const failures = [];
  const until = Date.now() + ms;
  while (Date.now() < until) {
    try {
      assert.equal((await consumer.poll(200)).count(), 0, 'records read');
    } catch (error) {
      if (error instanceof assert.AssertionError) throw error;
      failures.push(error);
    }
  }
  return failures;
}

it(
  "with the cluster's CA as PEM, inline or in a file, the application reads over TLS",
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      await produce(topic, values('order', 3), cluster.configs);
      const ca = cluster.cluster.ca_certificate_pem;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'js-it-tls-'));
      try {
        const file = path.join(dir, 'ca.pem');
        fs.writeFileSync(file, ca);
        for (const trust of [
          { 'ssl.truststore.type': 'PEM', 'ssl.truststore.certificates': ca },
          { 'ssl.truststore.type': 'PEM', 'ssl.truststore.location': file },
        ]) {
          const consumer = stringConsumer(tlsConfigs(cluster.listeners('SSL'), freshName('group'), trust));
          await consumer.subscribe([topic]);
          /** @type {string[]} */
          const read = [];
          await pollUntil(
            consumer,
            () => read.length >= 3,
            (record) => void read.push(String(record.value)),
            'the records over TLS',
          );
          assert.deepEqual(
            read,
            values('order', 3).map((r) => r.value),
          );
          await consumer.close();
        }
      } finally {
        fs.rmSync(dir, { recursive: true, force: true });
      }
    }),
  TIMEOUT,
);

it(
  'no trust store for the CA: polls fail with SslAuthenticationError "SSL handshake failed", as Java\'s, again at each reconnect; the cause says the certificate is not trusted; close() is quick',
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      await produce(topic, values('order', 3), cluster.configs);
      const consumer = stringConsumer(tlsConfigs(cluster.listeners('SSL'), freshName('group')));
      await consumer.subscribe([topic]);
      const failures = await pollFailures(consumer, 5000);

      assert.ok(failures.length >= 2, `${failures.length} failures in 5 s: one for each reconnect`);
      for (const failure of failures) {
        assert.ok(failure instanceof SslAuthenticationError, String(failure));
        assert.equal(failure.message, 'SSL handshake failed');
        // The TLS library's own words, which differ from Java's and from one
        // platform to another.
        assert.ok(failure.cause instanceof Error && /certificate/i.test(failure.cause.message), String(failure.cause));
      }
      const closing = Date.now();
      await consumer.close();
      assert.ok(Date.now() - closing < 5000, `close() took ${Date.now() - closing} ms`);
    }),
  TIMEOUT,
);

it(
  "security.protocol left at PLAINTEXT against the TLS port: nothing fails, as in Java; polls return nothing and committed() times out with Java's TimeoutError",
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      await produce(topic, values('order', 3), cluster.configs);
      const consumer = stringConsumer(
        tlsConfigs(cluster.listeners('SSL'), freshName('group'), { 'security.protocol': 'PLAINTEXT', 'default.api.timeout.ms': 3000 }),
      );
      await consumer.subscribe([topic]);
      assert.deepEqual(await pollFailures(consumer, 3000), [], 'no error from a poll');
      await assert.rejects(consumer.committed([tp(topic)]), (/** @type {unknown} */ e) => {
        assert.ok(e instanceof TimeoutError, String(e));
        assert.equal(
          e.message,
          `Timeout of 3000ms expired before the last committed offset for partitions [${topic}-0] could be determined. Try tuning default.api.timeout.ms larger to relax the threshold.`,
        );
        return true;
      });
      await consumer.close();
    }),
  TIMEOUT,
);

it(
  "a listener that wants a client certificate, and the application has none: polls fail with SslAuthenticationError, as Java's",
  () =>
    withCluster({ serverProperties: { 'listener.name.ssl.ssl.client.auth': 'required' } }, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      await produce(topic, values('order', 3), cluster.configs);
      const consumer = stringConsumer(
        tlsConfigs(cluster.listeners('SSL'), freshName('group'), {
          'ssl.truststore.type': 'PEM',
          'ssl.truststore.certificates': cluster.cluster.ca_certificate_pem,
        }),
      );
      await consumer.subscribe([topic]);
      const failures = await pollFailures(consumer, 3000);

      assert.ok(failures.length >= 1, 'no failure in 3 s');
      for (const failure of failures) {
        assert.ok(failure instanceof SslAuthenticationError, String(failure));
        assert.equal(failure.message, 'Failed to process post-handshake messages');
        assert.ok(failure.cause instanceof Error && /certificate/i.test(failure.cause.message), String(failure.cause));
      }
      await consumer.close();
    }),
  TIMEOUT,
);

offline(
  "a trust store in Java's JKS or PKCS12 format fails the constructor with ConfigError and how to convert it to PEM; a JKS file with the type left out fails as a file without certificates",
  () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'js-it-tls-'));
    try {
      // A JKS store starts with 0xFEEDFEED; this client never gets past the
      // type, or finds no PEM block in the file.
      const jks = path.join(dir, 'truststore.jks');
      fs.writeFileSync(jks, Buffer.from('feedfeed0000000200000001', 'hex'));
      /**
       * The cause of the constructor's failure with `trust`.
       *
       * @param {ConsumerConfigs} trust
       */
      const constructorFailure = (trust) => {
        try {
          stringConsumer(tlsConfigs('127.0.0.1:9093', freshName('group'), trust));
        } catch (error) {
          assert.ok(error instanceof KafkaError, String(error));
          assert.equal(error.message, 'Failed to construct kafka consumer');
          assert.ok(error.cause instanceof ConfigError, String(error.cause));
          return error.cause.message;
        }
        assert.fail('the constructor accepted it');
      };

      assert.match(
        constructorFailure({ 'ssl.truststore.type': 'JKS', 'ssl.truststore.location': jks, 'ssl.truststore.password': 'changeit' }),
        /^Failed to create channel builder: JKS format is not supported for truststore\b.*Convert to PEM format using: keytool -exportcert /,
      );
      assert.match(
        constructorFailure({ 'ssl.truststore.type': 'PKCS12', 'ssl.truststore.location': path.join(dir, 'truststore.p12') }),
        /^Failed to create channel builder: PKCS12 format is not supported for truststore\b.*Convert to PEM format using: openssl pkcs12 /,
      );
      assert.equal(
        constructorFailure({ 'ssl.truststore.location': jks, 'ssl.truststore.password': 'changeit' }),
        `Failed to create channel builder: No certificates found in truststore file '${jks}'`,
      );
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  },
  TIMEOUT,
);
