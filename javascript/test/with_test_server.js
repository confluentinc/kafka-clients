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

// node test/with_test_server.js <plaintext|ssl|sasl> <command> [args...]
//
// Runs `command` with a Kafka cluster to test against, and exits with its
// status. The cluster belongs to a Kafka test server this script starts and
// stops, or to the running one KAFKA_TEST_SERVER_ADDRESS names. When
// KAFKA_BOOTSTRAP_SERVERS is already set, `plaintext` only runs the command.
//
// The command finds the cluster in its environment:
//   plaintext  KAFKA_BOOTSTRAP_SERVERS
//   ssl        KAFKA_SSL_BOOTSTRAP_SERVERS and KAFKA_SSL_PLAINTEXT_BOOTSTRAP_SERVERS,
//              and those of a second cluster whose SSL listener requires a
//              client certificate: KAFKA_MTLS_BOOTSTRAP_SERVERS and
//              KAFKA_MTLS_PLAINTEXT_BOOTSTRAP_SERVERS
//   sasl       KAFKA_SASL_PLAINTEXT_BOOTSTRAP_SERVERS, KAFKA_SASL_SSL_BOOTSTRAP_SERVERS and
//              KAFKA_SASL_ADMIN_BOOTSTRAP_SERVERS, the PLAINTEXT listener
// `ssl` and `sasl` give the brokers the certificates `make security-certs`
// wrote into KAFKA_SECURITY_DIR.
//
// KAFKA_TEST_SERVER_ADDRESS, KAFKA_TEST_CLUSTER and, for a server this script
// started, KAFKA_TEST_SERVER_PID let the tests run Kafka's tools and pause or
// restart the broker (_test_server.js).

const { spawn } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const { TestServer, bootstrapServers, startServer } = require('./_test_server');

/** @typedef {import('./_test_server').Cluster} Cluster */

/** @param {string} name */
function certificate(name) {
  const dir = process.env.KAFKA_SECURITY_DIR;
  if (!dir) throw new Error('KAFKA_SECURITY_DIR is not set: run `make security-certs`');
  return fs.readFileSync(path.join(dir, name), 'utf8');
}

/**
 * The server properties that give `listener` the certificates in
 * KAFKA_SECURITY_DIR instead of the test server's own.
 *
 * @param {'ssl' | 'sasl_ssl'} listener
 */
function certificates(listener) {
  const prefix = `listener.name.${listener}.ssl`;
  return {
    [`${prefix}.keystore.type`]: 'PEM',
    [`${prefix}.keystore.certificate.chain`]: certificate('broker.pem'),
    [`${prefix}.keystore.key`]: certificate('broker.key'),
    [`${prefix}.truststore.type`]: 'PEM',
    [`${prefix}.truststore.certificates`]: certificate('ca.pem'),
  };
}

const SASL_USERS =
  'org.apache.kafka.common.security.plain.PlainLoginModule required ' +
  'username="admin" password="admin-secret" user_admin="admin-secret" user_alice="alice-secret";';

/**
 * Each profile: the server properties of its clusters, and the variables the
 * tests read them from.
 *
 * @type {Record<string, { clusters: () => Record<string, string>[], env: (...clusters: Cluster[]) => Record<string, string> }>}
 */
const PROFILES = {
  plaintext: {
    clusters: () => [{}],
    env: (cluster) => ({ KAFKA_BOOTSTRAP_SERVERS: bootstrapServers(cluster, 'PLAINTEXT') }),
  },
  ssl: {
    clusters: () => [certificates('ssl'), { ...certificates('ssl'), 'listener.name.ssl.ssl.client.auth': 'required' }],
    env: (tls, mtls) => ({
      KAFKA_TEST_LISTENER: 'SSL',
      KAFKA_SSL_BOOTSTRAP_SERVERS: bootstrapServers(tls, 'SSL'),
      KAFKA_SSL_PLAINTEXT_BOOTSTRAP_SERVERS: bootstrapServers(tls, 'PLAINTEXT'),
      KAFKA_MTLS_BOOTSTRAP_SERVERS: bootstrapServers(mtls, 'SSL'),
      KAFKA_MTLS_PLAINTEXT_BOOTSTRAP_SERVERS: bootstrapServers(mtls, 'PLAINTEXT'),
    }),
  },
  // admin, and ANONYMOUS (the PLAINTEXT listener), are super users; alice has
  // only the ACLs a test gives her.
  sasl: {
    clusters: () => [
      {
        ...certificates('sasl_ssl'),
        'listener.name.sasl_plaintext.plain.sasl.jaas.config': SASL_USERS,
        'listener.name.sasl_ssl.plain.sasl.jaas.config': SASL_USERS,
        'authorizer.class.name': 'org.apache.kafka.metadata.authorizer.StandardAuthorizer',
        'super.users': 'User:admin;User:ANONYMOUS',
        'delegation.token.secret.key': 'js-tests-delegation-token-secret',
      },
    ],
    env: (cluster) => ({
      KAFKA_TEST_LISTENER: 'SASL_SSL',
      KAFKA_SASL_PLAINTEXT_BOOTSTRAP_SERVERS: bootstrapServers(cluster, 'SASL_PLAINTEXT'),
      KAFKA_SASL_SSL_BOOTSTRAP_SERVERS: bootstrapServers(cluster, 'SASL_SSL'),
      KAFKA_SASL_ADMIN_BOOTSTRAP_SERVERS: bootstrapServers(cluster, 'PLAINTEXT'),
    }),
  },
};

/**
 * Runs `command` with `env` added to the environment; its exit status, or 1
 * when a signal ended it.
 *
 * @param {string} command
 * @param {string[]} args
 * @param {Record<string, string>} env
 * @returns {Promise<number>}
 */
function run(command, args, env) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { stdio: 'inherit', env: { ...process.env, ...env } });
    child.once('error', reject);
    child.once('exit', (status) => resolve(status ?? 1));
    // The terminal sends Ctrl+C to the command too; this process outlives it,
    // to destroy the clusters. `kill` reaches only this process. A terminal
    // that closes sends SIGHUP: dying of it would leave a paused server behind,
    // which cannot see that its standard input closed.
    process.on('SIGINT', () => {});
    process.on('SIGTERM', () => void child.kill('SIGTERM'));
    process.on('SIGHUP', () => void child.kill('SIGHUP'));
  });
}

/** @param {string[]} argv */
async function main([name = '', command, ...args]) {
  const profile = PROFILES[name];
  if (profile === undefined || command === undefined)
    throw new Error(`usage: with_test_server.js <${Object.keys(PROFILES).join('|')}> <command> [args...]`);
  if (name === 'plaintext' && process.env.KAFKA_BOOTSTRAP_SERVERS) return run(command, args, {});

  const running = process.env.KAFKA_TEST_SERVER_ADDRESS;
  const started = running ? null : await startServer();
  try {
    const address = started ? started.address : /** @type {string} */ (running);
    const server = new TestServer(address);
    /** @type {Cluster[]} */
    const clusters = [];
    try {
      for (const properties of profile.clusters()) clusters.push(await server.createCluster(properties));
      return await run(command, args, {
        ...profile.env(...clusters),
        KAFKA_TEST_SERVER_ADDRESS: address,
        KAFKA_TEST_CLUSTER: /** @type {Cluster} */ (clusters[0]).id,
        // Windows has no signal that pauses a process.
        ...(started && process.platform !== 'win32' ? { KAFKA_TEST_SERVER_PID: String(started.pid) } : {}),
      });
    } finally {
      // Stopping the server destroys its clusters.
      if (running) for (const cluster of clusters) await server.destroyCluster(cluster.id);
      server.close();
    }
  } finally {
    await started?.stop();
  }
}

main(process.argv.slice(2)).then(
  (status) => {
    process.exitCode = status;
  },
  (error) => {
    console.error(error);
    process.exitCode = 1;
  },
);
