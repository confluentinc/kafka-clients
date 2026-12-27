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

// What the consumer use-case tests (consumer_use_*.test.js and
// consumer_fail_*.test.js) share: the broker, fresh names, string records
// written as an application writes them, the configuration an application's
// consumer starts from, polling to a condition, and closing what a test left
// open.

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const path = require('node:path');

const { TopicPartition } = require('@confluentinc/kafka-javascript/common');
const { StringDeserializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { CloseOptions, KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { HAS_TEST_SERVER, withTestServer } = require('../_test_server');
const { createTopic, waitForBroker } = require('./_fetch_records');
const { testBroker } = require('./_security');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} ConsumerConfigs */
/** @typedef {import('@confluentinc/kafka-javascript/producer').ProducerConfigs} ProducerConfigs */
/** @typedef {'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL'} Protocol */
/** @typedef {{ 'bootstrap.servers': string, 'security.protocol': 'PLAINTEXT' }} PlaintextConfigs */
/**
 * A cluster of a test's own on the test server: `bootstrap` lists every
 * broker's PLAINTEXT listener, `listeners` those of another protocol,
 * `configs` the keys that point a client at it over PLAINTEXT whatever the
 * run's listener (`extra` for `produce` and `committedOffset`), and
 * `appConfigs` is the module's `appConfigs` for this cluster. `startBroker`
 * returns once every running broker sees the others again.
 *
 * @typedef {{
 *   bootstrap: string,
 *   configs: PlaintextConfigs,
 *   cluster: import('../_test_server').Cluster,
 *   listeners: (protocol: Protocol) => string,
 *   appConfigs: (group: string, extra?: ConsumerConfigs) => ConsumerConfigs,
 *   stopBroker: (nodeId: number) => Promise<void>,
 *   startBroker: (nodeId: number) => Promise<void>,
 * }} OwnCluster
 */
/**
 * A record a test writes; a string key or value is written as its UTF-8 bytes.
 *
 * @typedef {{
 *   key?: string | Uint8Array | null,
 *   value: string | Uint8Array | null,
 *   partition?: number,
 *   timestamp?: bigint,
 *   headers?: [string, Uint8Array | null][],
 * }} Outgoing
 */

const { plaintext: BOOTSTRAP, skip: SKIP, clientConfigs } = testBroker();

/**
 * Why the tests that create a cluster of their own skip, or false: they
 * create it on the test server test/with_test_server.js started.
 */
const SKIP_CLUSTER = SKIP || (HAS_TEST_SERVER ? false : 'KAFKA_TEST_SERVER_ADDRESS or KAFKA_TEST_CLUSTER is not set: no test server');

/**
 * CommitFailedError's message for a commit from a member the group no longer
 * has: Java's CommitRequestManager's.
 */
const UNKNOWN_MEMBER_COMMIT = 'OffsetCommit failed with unknown member ID. The coordinator is not aware of this member.';

/** How long a test waits on the broker for what it expects. */
const DEADLINE_MS = 60000;
/** A test's own timeout. */
const TIMEOUT = 180000;

/** @type {Set<KafkaConsumer<any, any>>} */
const open = new Set();
/** @type {Set<import('node:child_process').ChildProcess>} */
const children = new Set();

/**
 * Registers what every use-case file needs: a broker that listens before the
 * first test, and every consumer and child process a test left open closed
 * after it. Prints, once, why the file skips.
 *
 * @param {string} what the use case, for the skip message
 * @returns {jest.It} `test`, or `test.skip` without a broker
 */
function useCaseTests(what) {
  if (SKIP) console.log(`skipping the ${what} use-case tests: ${SKIP}`);
  beforeAll(async () => {
    if (!SKIP) await waitForBroker(BOOTSTRAP);
  }, 90_000);
  afterEach(async () => {
    for (const child of children) child.kill('SIGKILL');
    children.clear();
    for (const consumer of open) await consumer.close({ option: CloseOptions.timeout({ timeout: 0 }) }).catch(() => {});
    open.clear();
  });
  return SKIP ? test.skip : test;
}

let count = 0;
/** @param {string} what */
function freshName(what) {
  return `js-it-use-${what}-${process.pid}-${Date.now()}-${count++}`;
}

/**
 * A new topic, with `configs`, `replicationFactor` replicas of each partition,
 * on the cluster `bootstrap` names: the run's by default.
 *
 * @param {string} what
 * @param {number} [partitions]
 * @param {{ configs?: Record<string, string>, replicationFactor?: number, bootstrap?: string }} [options]
 * @returns {Promise<string>} its name
 */
async function newTopic(what, partitions = 1, { configs = {}, replicationFactor = 1, bootstrap = BOOTSTRAP } = {}) {
  const topic = freshName(what);
  await createTopic(bootstrap, topic, { partitions, configs, replicationFactor });
  return topic;
}

/**
 * @param {string} topic
 * @param {number} [partition]
 */
function tp(topic, partition = 0) {
  return new TopicPartition({ topic, partition });
}

/** @param {string | Uint8Array | null | undefined} data */
function bytes(data) {
  return typeof data === 'string' ? Buffer.from(data) : (data ?? null);
}

/**
 * Writes `records` to `topic`, in order within each partition, and returns
 * once the broker has acknowledged every one. `extra` adds or replaces
 * producer keys, such as another cluster's `bootstrap.servers`.
 *
 * @param {string} topic
 * @param {Outgoing[]} records
 * @param {ProducerConfigs} [extra]
 */
async function produce(topic, records, extra = {}) {
  const producer = new KafkaProducer({ configs: { ...clientConfigs(), acks: 'all', ...extra } });
  try {
    const futures = [];
    for (const record of records) {
      futures.push(
        await producer.send(
          new ProducerRecord({
            topic,
            partition: record.partition ?? null,
            timestamp: record.timestamp ?? null,
            key: bytes(record.key),
            value: bytes(record.value),
            headers: record.headers ?? [],
          }),
        ),
      );
    }
    await producer.flush();
    for (const future of futures) await future.get();
  } finally {
    await producer.close();
  }
}

/**
 * `count` records of `prefix-0`, `prefix-1`, ... to `partition`.
 *
 * @param {string} prefix
 * @param {number} count
 * @param {number} [partition]
 * @returns {Outgoing[]}
 */
function values(prefix, count, partition = 0) {
  return Array.from({ length: count }, (_, i) => ({ partition, value: `${prefix}-${i}` }));
}

/**
 * The configuration an application's consumer starts from: the consumer
 * group protocol, `group`, the earliest offset when the group has none, and
 * commits the application makes; `extra` adds or replaces keys.
 *
 * @param {string} group
 * @param {ConsumerConfigs} [extra]
 * @returns {ConsumerConfigs}
 */
function appConfigs(group, extra = {}) {
  return { ...clientConfigs(), ...groupConfigs(group), ...extra };
}

/**
 * @param {string} group
 * @returns {ConsumerConfigs}
 */
function groupConfigs(group) {
  return { 'group.protocol': 'consumer', 'group.id': group, 'auto.offset.reset': 'earliest', 'enable.auto.commit': false };
}

/**
 * A consumer of string keys and values, closed after the test if the test
 * does not close it.
 *
 * @param {ConsumerConfigs} configs
 * @returns {KafkaConsumer<string, string>}
 */
function stringConsumer(configs) {
  return track(new KafkaConsumer({ configs, keyDeserializer: new StringDeserializer(), valueDeserializer: new StringDeserializer() }));
}

/**
 * Closes `consumer` after the test if the test does not close it.
 *
 * @template {KafkaConsumer<any, any>} C
 * @param {C} consumer
 * @returns {C}
 */
function track(consumer) {
  open.add(consumer);
  return consumer;
}

/**
 * Polls `consumer` until `done()` holds, handing each record to `handle`
 * in order; fails when the deadline passes first.
 *
 * @template K, V
 * @param {KafkaConsumer<K, V>} consumer
 * @param {() => boolean} done
 * @param {(record: import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<K, V>) => unknown} handle
 * @param {string} what what `done()` waits for, for the failure's message
 */
async function pollUntil(consumer, done, handle, what) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s`);
    for (const record of await consumer.poll(200)) await handle(record);
  }
}

/**
 * The first batch a poll returns that has records.
 *
 * @template K, V
 * @param {KafkaConsumer<K, V>} consumer
 * @returns {Promise<import('@confluentinc/kafka-javascript/consumer').ConsumerRecords<K, V>>}
 */
async function nextBatch(consumer) {
  const deadline = Date.now() + DEADLINE_MS;
  for (;;) {
    assert.ok(Date.now() < deadline, `no records within ${DEADLINE_MS / 1000} s`);
    const records = await consumer.poll(200);
    if (!records.isEmpty()) return records;
  }
}

/**
 * The offset `group` has committed for `partition`, or null, read by a
 * consumer of the group that does not join it. `extra` adds or replaces its
 * keys, such as another cluster's `bootstrap.servers`.
 *
 * @param {string} group
 * @param {TopicPartition} partition
 * @param {ConsumerConfigs} [extra]
 * @returns {Promise<bigint | null>}
 */
async function committedOffset(group, partition, extra = {}) {
  const reader = new KafkaConsumer({ configs: { ...clientConfigs(), 'group.protocol': 'consumer', 'group.id': group, ...extra } });
  try {
    return (await reader.committed([partition])).get(partition)?.offset ?? null;
  } finally {
    await reader.close();
  }
}

/** @param {number} ms */
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * The value of the consumer's client-wide metric `name` of `group`, the one
 * tagged with the client id alone, or null when it has none.
 *
 * @param {KafkaConsumer<any, any>} consumer
 * @param {string} name
 * @param {string} [group]
 * @returns {number | null}
 */
function metricValue(consumer, name, group = 'consumer-fetch-manager-metrics') {
  const found = [...consumer.metrics()].find(([metric]) => metric.name() === name && metric.group() === group && metric.tags().size === 1);
  return found ? Number(found[1].metricValue()) : null;
}

/**
 * Runs `body` against a new cluster of `brokers` brokers, one by default, that
 * `serverProperties` configure, created on the test server for it and
 * destroyed after.
 *
 * @template T
 * @param {{ brokers?: number, serverProperties?: Record<string, string> }} options
 * @param {(cluster: OwnCluster) => Promise<T>} body
 * @returns {Promise<T>}
 */
function withCluster({ brokers = 1, serverProperties = {} }, body) {
  return withTestServer(async (server) => {
    const cluster = await server.createCluster(serverProperties, brokers);
    try {
      /** @param {Protocol} protocol */
      const listeners = (protocol) =>
        cluster.brokers
          .map((broker) => broker.listeners.find((each) => each.protocol === `SECURITY_PROTOCOL_${protocol}`))
          .filter((each) => each !== undefined)
          .map((each) => `${each.host}:${each.port}`)
          .join(',');
      const bootstrap = listeners('PLAINTEXT');
      /** @type {PlaintextConfigs} */
      const configs = { 'bootstrap.servers': bootstrap, 'security.protocol': 'PLAINTEXT' };
      return await body({
        bootstrap,
        configs,
        cluster,
        listeners,
        appConfigs: (group, extra = {}) => ({ ...configs, ...groupConfigs(group), ...extra }),
        stopBroker: (nodeId) => server.stopBroker(cluster.id, nodeId),
        startBroker: async (nodeId) => {
          await server.startBroker(cluster.id, nodeId);
          await server.waitForReadyBrokers(cluster.id);
        },
      });
    } finally {
      await server.destroyCluster(cluster.id);
    }
  });
}

/**
 * Runs `body` while the brokers answer the next `count` requests that
 * KafkaApis's `handler`, such as handleOffsetCommitRequest, gets from the
 * client `clientId` with the error `error`, the name of an
 * org.apache.kafka.common.protocol.Errors constant, such as
 * COORDINATOR_LOAD_IN_PROGRESS. The test server's mock injector installs the
 * interceptor on the brokers of every cluster; it acts on `clientId` alone,
 * and is removed after `body`.
 *
 * @template T
 * @param {{ handler: string, clientId: string, count: number, error: string }} failure
 * @param {() => Promise<T>} body
 * @returns {Promise<T>}
 */
function withFailingRequests({ handler, clientId, count, error }, body) {
  const source = `
package mockinterceptors;

import static net.bytebuddy.matcher.ElementMatchers.named;

import io.confluent.kafka.mockinjector.api.Interceptors;
import io.confluent.kafka.mockinjector.api.MockInterceptor;
import io.confluent.kafka.mockinjector.api.RegistrationId;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.network.Request;

public class FailRequests implements MockInterceptor, Predicate<String> {
    private final AtomicInteger remaining = new AtomicInteger(${count});

    @Override
    public AgentBuilder configure(AgentBuilder builder, String registrationId) {
        return builder.type(named("kafka.server.KafkaApis"))
                .transform(Interceptors.advice(registrationId).advice(named(${JSON.stringify(handler)}), Enter.class.getName()));
    }

    @Override
    public boolean test(String requestClientId) {
        return ${JSON.stringify(clientId)}.equals(requestClientId) && remaining.getAndDecrement() > 0;
    }

    public static class Enter {
        @Advice.OnMethodEnter
        @SuppressWarnings("unchecked")
        static void enter(@RegistrationId String id, @Advice.Argument(0) Request request) {
            Predicate<String> fails = (Predicate<String>) Interceptors.get(id);
            if (fails != null && fails.test(request.context().clientId())) {
                throw Errors.${error}.exception();
            }
        }
    }
}
`;
  return withTestServer(async (server) => {
    const id = await server.uploadInterceptor(source);
    try {
      return await body();
    } finally {
      await server.deleteInterceptor(id);
    }
  });
}

/**
 * An application of its own process, test/integration/_use_case_app.js, that
 * consumes `topic` with `configs`, killed after the test if still running.
 * `events` fills with what it reports, one object a line; `exited` settles
 * with its exit code.
 *
 * @param {ConsumerConfigs} configs
 * @param {string} topic
 * @param {number} [maxRecords] how many records it handles before it stops by itself; all when absent
 */
function startApp(configs, topic, maxRecords) {
  const args = [path.join(__dirname, '_use_case_app.js'), JSON.stringify(configs), topic];
  if (maxRecords !== undefined) args.push(String(maxRecords));
  const child = spawn(process.execPath, args, { stdio: ['ignore', 'pipe', 'pipe'] });
  children.add(child);
  /** @type {Record<string, unknown>[]} */
  const events = [];
  let stderr = '';
  let pending = '';
  child.stdout.setEncoding('utf8');
  child.stdout.on('data', (/** @type {string} */ chunk) => {
    pending += chunk;
    const lines = pending.split('\n');
    pending = lines.pop() ?? '';
    for (const line of lines) if (line) events.push(JSON.parse(line));
  });
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', (/** @type {string} */ chunk) => {
    stderr += chunk;
  });
  /** @type {Promise<number | null>} */
  const exited = new Promise((resolve) => child.once('exit', (code) => resolve(code)));
  return {
    child,
    events,
    exited,
    stderr: () => stderr,
    /**
     * Waits until the app has reported an event `matches` accepts.
     *
     * @param {(event: Record<string, unknown>) => boolean} matches
     * @param {string} what
     */
    async waitFor(matches, what) {
      const deadline = Date.now() + DEADLINE_MS;
      while (!events.some(matches)) {
        assert.ok(Date.now() < deadline, `the app did not report ${what} within ${DEADLINE_MS / 1000} s; stderr: ${stderr}`);
        await sleep(50);
      }
    },
  };
}

module.exports = {
  BOOTSTRAP,
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  UNKNOWN_MEMBER_COMMIT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  metricValue,
  newTopic,
  nextBatch,
  pollUntil,
  produce,
  sleep,
  startApp,
  stringConsumer,
  tp,
  track,
  useCaseTests,
  values,
  withCluster,
  withFailingRequests,
};
