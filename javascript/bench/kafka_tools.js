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

// Kafka's kafka-producer-perf-test.sh (one Java producer) from KAFKA_BIN: the
// load of a consumer test run by hand (`cargo xtask perf-cloud` starts its own)
// and the source records of a TXN_MODE=eos test, as the Python harnesses
// spawn it. Its settings go through a --producer.config properties file:
// --producer-props splits each token on "=", which the JAAS value contains
// more than once.

const { spawn } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { jaasConfig } = require('./performance_common');

/**
 * Writes the producer's properties: bootstrap servers, acks=1, the
 * compression when given, and SASL in Java's form.
 *
 * @param {{bootstrapServers: string, sasl: any, compressionType?: string | null}} options the settings
 * @returns {string} the file's path; it holds the SASL password, so the caller deletes it
 */
function writeProducerProperties({ bootstrapServers, sasl, compressionType = null }) {
  const props = { 'bootstrap.servers': bootstrapServers, acks: '1' };
  if (compressionType) props['compression.type'] = compressionType;
  if (sasl !== null) {
    props['security.protocol'] = sasl.securityProtocol;
    props['sasl.mechanism'] = sasl.mechanism;
    props['sasl.jaas.config'] = jaasConfig(sasl);
  }
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'perf-producer-'));
  const file = path.join(dir, 'producer.properties');
  // One logical line per entry: a raw newline would end it.
  const text = Object.entries(props)
    .map(([k, v]) => `${k}=${String(v).split(/\s+/).join(' ')}`)
    .join('\n');
  fs.writeFileSync(file, `${text}\n`, { mode: 0o600 });
  return file;
}

/**
 * Deletes a properties file and its directory, quietly.
 *
 * @param {string} file the file
 */
function removeProperties(file) {
  try {
    fs.rmSync(path.dirname(file), { recursive: true, force: true });
  } catch {
    // Nothing to do.
  }
}

/**
 * Starts kafka-producer-perf-test.sh, its output in `logFile`.
 *
 * @param {object} options what to produce
 * @param {string} options.kafkaBin Kafka's bin directory
 * @param {string} options.topic the topic
 * @param {number} options.numRecords the records
 * @param {number} options.recordSize bytes per record
 * @param {number} options.throughput records per second, -1 for no limit
 * @param {string} options.bootstrapServers the bootstrap servers
 * @param {any} options.sasl the SASL settings, or null
 * @param {string | null} [options.compressionType] the compression, or null for its default
 * @param {string} options.logFile where its output goes
 * @returns {{child: import('node:child_process').ChildProcess, exited: Promise<number>, stop: () => void}} the process
 */
function startPerfProducer({
  kafkaBin,
  topic,
  numRecords,
  recordSize,
  throughput,
  bootstrapServers,
  sasl,
  compressionType = null,
  logFile,
}) {
  const props = writeProducerProperties({ bootstrapServers, sasl, compressionType });
  const bin = path.join(kafkaBin, 'kafka-producer-perf-test.sh');
  const args = [
    '--topic',
    topic,
    '--num-records',
    String(numRecords),
    '--record-size',
    String(recordSize),
    '--throughput',
    String(throughput),
    '--producer.config',
    props,
  ];
  const out = fs.openSync(logFile, 'w');
  let child;
  try {
    child = spawn(bin, args, { stdio: ['ignore', out, out] });
  } catch (e) {
    removeProperties(props);
    throw e;
  } finally {
    fs.closeSync(out);
  }
  const exited = new Promise((resolve) => {
    child.on('error', (e) => {
      console.log(`kafka-producer-perf-test.sh failed to start: ${e.message}`);
      resolve(-1);
    });
    child.on('exit', (code, signal) => resolve(code === null ? (signal === null ? -1 : 128) : code));
  }).finally(() => removeProperties(props));
  return {
    child,
    exited,
    stop: () => {
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    },
  };
}

module.exports = { writeProducerProperties, removeProperties, startPerfProducer };
