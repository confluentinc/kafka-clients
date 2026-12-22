#!/usr/bin/env node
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

// CREATE_TOPIC's delete-and-create, in a child process of a performance test
// so that the process measured loads one client only. The admin client is the
// librdkafka-based one (baseline/), whatever CLIENT_VERSION is, as Python's
// recreate_topic uses confluent-kafka's AdminClient for either of its clients.
// It deletes the topic (absent is fine), waits 10 s, creates it with
// PARTITIONS partitions (-1: the broker's default) and the broker's default
// replication factor, and waits 10 s. `cargo xtask perf-cloud` creates the
// topics itself and runs the harnesses with CREATE_TOPIC=False.
//
// Usage: echo '<json {bootstrapServers, topic, partitions, sasl}>' | node topic_admin.js

const { requireLibrdkafkaClient } = require('./baseline');
const { errorText, sleep } = require('./performance_common');

// librdkafka's error codes: UNKNOWN_TOPIC_OR_PART and TOPIC_ALREADY_EXISTS.
const UNKNOWN_TOPIC_OR_PART = 3;
const TOPIC_ALREADY_EXISTS = 36;

/**
 * A callback-style call as a Promise.
 *
 * @param {(cb: (err: any) => void) => void} fn the call
 * @returns {Promise<void>} its completion
 */
function call(fn) {
  return new Promise((resolve, reject) => fn((err) => (err ? reject(err) : resolve())));
}

/**
 * Deletes and re-creates the topic.
 *
 * @param {{bootstrapServers: string, topic: string, partitions: number, sasl: any}} args what to do
 */
async function recreateTopic({ bootstrapServers, topic, partitions, sasl }) {
  const Kafka = requireLibrdkafkaClient();
  const conf = { 'bootstrap.servers': bootstrapServers };
  if (sasl) {
    conf['security.protocol'] = sasl.securityProtocol;
    conf['sasl.mechanism'] = sasl.mechanism;
    conf['sasl.username'] = sasl.username;
    conf['sasl.password'] = sasl.password;
  }
  const admin = Kafka.AdminClient.create(conf);
  try {
    console.log(`>>> CREATE_TOPIC: deleting topic '${topic}' (ignored if absent) ...`);
    try {
      await call((cb) => admin.deleteTopic(topic, 30000, cb));
      console.log(`>>> deleted '${topic}'`);
    } catch (e) {
      if (e.code !== UNKNOWN_TOPIC_OR_PART) throw e;
      console.log(`>>> '${topic}' did not exist (ok)`);
    }
    console.log('>>> waiting 10s after delete ...');
    await sleep(10000);
    const shown = partitions < 0 ? 'broker-default' : partitions;
    console.log(`>>> CREATE_TOPIC: creating topic '${topic}' (partitions=${shown}, rf=broker-default) ...`);
    try {
      await call((cb) => admin.createTopic({ topic, num_partitions: partitions, replication_factor: -1 }, 30000, cb));
      console.log(`>>> created '${topic}'`);
    } catch (e) {
      if (e.code !== TOPIC_ALREADY_EXISTS) throw e;
      console.log(`>>> '${topic}' already exists (ok)`);
    }
    console.log('>>> waiting 10s after create ...');
    await sleep(10000);
  } finally {
    admin.disconnect();
  }
}

if (require.main === module) {
  recreateTopic(JSON.parse(require('node:fs').readFileSync(0, 'utf8'))).then(
    () => {
      process.exitCode = 0;
    },
    (e) => {
      console.error(`recreate_topic failed: ${errorText(e)}`);
      process.exitCode = 1;
    },
  );
}

/**
 * CREATE_TOPIC: deletes and re-creates the topic in a child process. The
 * arguments go on its stdin, not its command line, where `ps` would show the
 * SASL password (as Python's helper does).
 *
 * @param {{bootstrapServers: string, topic: string, partitions: number, sasl: any}} args what to do
 */
function recreateTopicInChild(args) {
  const { spawnSync } = require('node:child_process');
  const r = spawnSync(process.execPath, [__filename], { input: JSON.stringify(args), stdio: ['pipe', 'inherit', 'inherit'] });
  if (r.status !== 0) throw new Error(`recreate_topic of ${args.topic} failed (exit ${r.status})`);
}

module.exports = { recreateTopicInChild };
