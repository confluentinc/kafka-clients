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

// The Kafka test server (tools/kafka-test-server), which holds the clusters
// the broker-backed tests run against, over its gRPC API: starting it, and
// what its services do for the tests. test/with_test_server.js starts it and
// creates a run's cluster; the tests reach the same server through the
// variables that script sets.

const { spawn } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');

const ROOT = path.join(__dirname, '..', '..');
const SERVER = path.join(ROOT, 'tools', 'kafka-test-server');
const INSTALL = path.join(SERVER, 'build', 'install', 'kafka-test-server');
const PROTO = path.join(SERVER, 'src', 'main', 'proto', 'kafka_test_server.proto');
const DATA = path.join(ROOT, 'rust', 'target', 'kafka-test-server');
const LISTENING = 'Kafka test server listening on ';
const START_TIMEOUT_MS = 120_000;
const EXIT_TIMEOUT_MS = 60_000;

/**
 * @typedef {{ protocol: string, host: string, port: number }} Listener
 * @typedef {{ id: string, brokers: { node_id: number, listeners: Listener[] }[], ca_certificate_pem: string }} Cluster
 * @typedef {{ exit_code: number, stdout: Buffer, stderr: Buffer }} ToolResult
 */

/** A connection to a running test server. */
class TestServer {
  #clusters;
  #tools;
  #injector;

  /** @param {string} address */
  constructor(address) {
    const definition = protoLoader.loadSync(PROTO, { keepCase: true, longs: String, enums: String, defaults: true });
    const services = /** @type {any} */ (grpc.loadPackageDefinition(definition)).confluent.kafka.testserver;
    const credentials = grpc.credentials.createInsecure();
    this.#clusters = new services.KafkaClusterService(address, credentials);
    this.#tools = new services.KafkaToolService(address, credentials);
    this.#injector = new services.MockInjectorService(address, credentials);
  }

  /**
   * A new cluster with `brokers` brokers, nodes 0 and up, one by default, and
   * one controller of its own, so that a broker can be restarted. It returns
   * once every broker is ready.
   *
   * @param {Record<string, string>} [serverProperties]
   * @param {number} [brokers]
   * @returns {Promise<Cluster>}
   */
  createCluster(serverProperties = {}, brokers = 1) {
    return call(this.#clusters, 'CreateCluster', {
      brokers,
      controllers: 1,
      combined: false,
      disks_per_broker: 1,
      server_properties: {
        'transaction.state.log.replication.factor': '1',
        'transaction.state.log.min.isr': '1',
        'share.coordinator.state.topic.replication.factor': '1',
        'share.coordinator.state.topic.min.isr': '1',
        'group.initial.rebalance.delay.ms': '0',
        ...serverProperties,
      },
    });
  }

  /** @param {string} id */
  async destroyCluster(id) {
    await call(this.#clusters, 'DestroyCluster', { id });
  }

  /**
   * Stops a broker of the cluster cleanly: node `nodeId`, the first by default.
   *
   * @param {string} id
   * @param {number} [nodeId]
   */
  async stopBroker(id, nodeId = 0) {
    await call(this.#clusters, 'ShutdownBroker', { id, node_id: nodeId });
  }

  /**
   * Starts a stopped broker of the cluster again, on the same ports: node
   * `nodeId`, the first by default.
   *
   * @param {string} id
   * @param {number} [nodeId]
   */
  async startBroker(id, nodeId = 0) {
    await call(this.#clusters, 'StartBroker', { id, node_id: nodeId });
  }

  /**
   * Waits until every running broker of the cluster sees exactly the running
   * brokers as alive.
   *
   * @param {string} id
   * @param {number} [timeoutMs]
   */
  async waitForReadyBrokers(id, timeoutMs = 60_000) {
    await call(this.#clusters, 'WaitForReadyBrokers', { id, timeout_ms: timeoutMs });
  }

  /**
   * Runs the Kafka tool `mainClass` in a JVM of its own, to its end, with
   * `stdin`, when given, as its standard input.
   *
   * @param {string} mainClass
   * @param {string[]} args
   * @param {{ stdin?: Uint8Array }} [options]
   * @returns {Promise<ToolResult>}
   */
  runTool(mainClass, args, { stdin } = {}) {
    return call(this.#tools, 'RunTool', { main_class: mainClass, args, timeout_ms: 120_000, ...(stdin === undefined ? {} : { stdin }) });
  }

  /**
   * Starts the Kafka tool `mainClass`; the id `stopTool` takes.
   *
   * @param {string} mainClass
   * @param {string[]} args
   * @returns {Promise<string>}
   */
  async startTool(mainClass, args) {
    return (await call(this.#tools, 'StartTool', { main_class: mainClass, args })).id;
  }

  /**
   * Kills a started tool if it still runs, and gives its output.
   *
   * @param {string} id
   * @returns {Promise<ToolResult>}
   */
  stopTool(id) {
    return call(this.#tools, 'StopTool', { id });
  }

  /**
   * Compiles `source`, the Java source of a mock interceptor
   * (io.confluent.kafka.mockinjector.api.MockInterceptor), in the server and
   * installs it on the brokers of every cluster: it changes how they answer
   * until `deleteInterceptor` removes it.
   *
   * @param {string} source
   * @returns {Promise<string>} the registration's id
   */
  async uploadInterceptor(source) {
    return (await call(this.#injector, 'Upload', { source })).id;
  }

  /**
   * Removes an interceptor `uploadInterceptor` installed.
   *
   * @param {string} id
   */
  async deleteInterceptor(id) {
    await call(this.#injector, 'Delete', { id });
  }

  /** Disconnects. The server keeps running. */
  close() {
    this.#clusters.close();
    this.#tools.close();
    this.#injector.close();
  }
}

/**
 * @param {any} client
 * @param {string} method
 * @param {object} request
 * @returns {Promise<any>}
 */
function call(client, method, request) {
  return new Promise((resolve, reject) => {
    client[method](request, { deadline: Date.now() + 180_000 }, (/** @type {Error | null} */ error, /** @type {unknown} */ response) => {
      if (error) reject(new Error(`${method}: ${error.message}`, { cause: error }));
      else resolve(response);
    });
  });
}

/**
 * Starts a test server. It stops, and deletes its clusters, when `stop` closes
 * its standard input or this process ends.
 *
 * @returns {Promise<{ address: string, pid: number, stop: () => Promise<void> }>}
 */
async function startServer() {
  if (!fs.existsSync(path.join(INSTALL, 'lib')))
    throw new Error(`the Kafka test server is not built: run \`make test-server\` in the repository root (${INSTALL} is missing)`);
  const java = process.env.JAVA_HOME ? path.join(process.env.JAVA_HOME, 'bin', 'java') : 'java';
  fs.mkdirSync(DATA, { recursive: true });
  const log = path.join(DATA, 'javascript.log');
  const logFile = fs.openSync(log, 'w');
  // In a process group of its own: Ctrl+C stops the tests first, and then the
  // server, through its standard input.
  const server =
    /** @type {import('node:child_process').ChildProcessByStdio<import('node:stream').Writable, import('node:stream').Readable, null>} */ (
      spawn(
        java,
        [
          `@${path.join(INSTALL, 'server.args')}`,
          '-cp',
          path.join(INSTALL, 'lib', '*'),
          'io.confluent.kafka.testserver.TestServer',
          '--data-dir',
          DATA,
        ],
        { stdio: ['pipe', 'pipe', logFile], detached: true },
      )
    );
  fs.closeSync(logFile);
  // A server that died has closed its end already; its exit is what counts.
  server.stdin.on('error', () => {});
  /** @type {Promise<void>} */
  const exited = new Promise((resolve) => server.once('exit', () => resolve()));

  /** @type {string} */
  const address = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      server.kill('SIGKILL');
      reject(new Error(`the Kafka test server did not start within ${START_TIMEOUT_MS / 1000} s; see ${log}`));
    }, START_TIMEOUT_MS);
    server.once('error', (error) => {
      clearTimeout(timer);
      reject(new Error('the Kafka test server needs a JDK: set JAVA_HOME, or put java on PATH', { cause: error }));
    });
    server.once('exit', () => {
      clearTimeout(timer);
      reject(new Error(`the Kafka test server exited before it listened; see ${log}`));
    });
    let output = '';
    server.stdout.setEncoding('utf8');
    server.stdout.on('data', (chunk) => {
      output += chunk;
      const line = output.split('\n').find((each, i, lines) => i < lines.length - 1 && each.startsWith(LISTENING));
      if (line === undefined) return;
      clearTimeout(timer);
      server.stdout.removeAllListeners('data').resume();
      resolve(line.slice(LISTENING.length).trim());
    });
  });

  return {
    address,
    pid: /** @type {number} */ (server.pid),
    stop: async () => {
      // A test that ended inside a pause leaves the server stopped.
      if (process.platform !== 'win32') server.kill('SIGCONT');
      server.stdin.end();
      const timer = setTimeout(() => server.kill('SIGKILL'), EXIT_TIMEOUT_MS);
      await exited;
      clearTimeout(timer);
    },
  };
}

/**
 * The address of the listener of `cluster` for `protocol`.
 *
 * @param {Cluster} cluster
 * @param {'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL'} protocol
 */
function bootstrapServers(cluster, protocol) {
  const listener = cluster.brokers[0]?.listeners.find((each) => each.protocol === `SECURITY_PROTOCOL_${protocol}`);
  if (listener === undefined) throw new Error(`the cluster has no ${protocol} listener`);
  return `${listener.host}:${listener.port}`;
}

/**
 * Runs `body` with a connection to the server test/with_test_server.js runs
 * the tests against.
 *
 * @template T
 * @param {(server: TestServer) => Promise<T>} body
 * @returns {Promise<T>}
 */
async function withTestServer(body) {
  const address = process.env.KAFKA_TEST_SERVER_ADDRESS;
  if (!address) throw new Error('KAFKA_TEST_SERVER_ADDRESS is not set: no test server');
  const server = new TestServer(address);
  try {
    return await body(server);
  } finally {
    server.close();
  }
}

/** Whether the tests run against a cluster of the test server. */
const HAS_TEST_SERVER = Boolean(process.env.KAFKA_TEST_SERVER_ADDRESS && process.env.KAFKA_TEST_CLUSTER);

/**
 * What a test does to the broker itself, or `null` when the tests run against
 * a broker, or a server, that something else started: another run may be using
 * it. `pause` stops the server's process, which leaves the broker's
 * connections open and unanswered; `stop` is a clean shutdown of the broker
 * alone, and `start` starts it again.
 *
 * @returns {{ pause(): void, unpause(): void, stop(): Promise<void>, start(): Promise<void> } | null}
 */
function brokerControl() {
  const cluster = process.env.KAFKA_TEST_CLUSTER;
  const pid = Number(process.env.KAFKA_TEST_SERVER_PID);
  if (!cluster || !pid) return null;
  return {
    pause: () => void process.kill(pid, 'SIGSTOP'),
    unpause: () => void process.kill(pid, 'SIGCONT'),
    stop: () => withTestServer((server) => server.stopBroker(cluster)),
    start: () => withTestServer((server) => server.startBroker(cluster)),
  };
}

module.exports = { HAS_TEST_SERVER, TestServer, bootstrapServers, brokerControl, startServer, withTestServer };
