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

// What the use-case tests (consumer_use_*.test.js, consumer_fail_*.test.js,
// producer_use_*.test.js, producer_fail_*.test.js, and the same two of
// transaction_* and admin_*) share: the broker, fresh names, string records
// written as an application writes them, the configuration an application's
// consumer starts from, polling to a condition, reading a partition back as
// the broker holds it, and closing what a test left open.

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const path = require('node:path');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { Admin } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartition } = require('@confluentinc/kafka-javascript/common');
const { StringDeserializer, StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { CloseOptions, KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { HAS_TEST_SERVER, withTestServer } = require('../_test_server');
const { createTopic, fetchRecords, topicMetadata, waitForBroker } = require('./_fetch_records');
const { testBroker } = require('./_security');

/** @typedef {import('@confluentinc/kafka-javascript/admin').AdminClientConfigs} AdminClientConfigs */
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
/** @type {Set<KafkaProducer<any, any>>} */
const openProducers = new Set();
/** @type {Set<Admin>} */
const openAdmins = new Set();
/** @type {Set<import('node:child_process').ChildProcess>} */
const children = new Set();

/**
 * Registers what every use-case file needs: a broker that listens before the
 * first test, and every consumer, producer, admin client and child process a
 * test left open closed after it. Prints, once, why the file skips.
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
    for (const producer of openProducers) await producer.close({ timeout: 0 }).catch(() => {});
    openProducers.clear();
    for (const admin of openAdmins) await admin.close({ timeout: 0 }).catch(() => {});
    openAdmins.clear();
  });
  return SKIP ? test.skip : test;
}

/**
 * Runs `check`, assertions of Java's behaviour that a known issue of this
 * client still breaks, and expects them to fail: while they do, it prints the
 * failure and returns; once they pass, it fails, so that whoever fixes the
 * issue turns them back into plain assertions. An error that is not an
 * assertion's is thrown as it is. (`test.failing` would expect the whole test
 * to fail, but the light runner refuses it.)
 *
 * @param {string} issue where the issue is recorded, for the messages
 * @param {() => void | Promise<void>} check the assertions
 */
async function knownIssue(issue, check) {
  try {
    await check();
  } catch (e) {
    if (!(e instanceof assert.AssertionError)) throw e;
    console.log(`known issue (${issue}): ${e.message}`);
    return;
  }
  assert.fail(`known issue (${issue}): the check passes now, so make it a plain assertion again`);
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
 * A producer of string keys and values, as an application makes one, closed
 * at once after the test if the test does not close it.
 *
 * @param {ProducerConfigs} configs
 * @returns {KafkaProducer<string, string>}
 */
function stringProducer(configs) {
  /** @type {KafkaProducer<string, string>} */
  const producer = new KafkaProducer({ configs, keySerializer: new StringSerializer(), valueSerializer: new StringSerializer() });
  openProducers.add(producer);
  return producer;
}

/**
 * A transactional producer of string keys and values, as an application
 * makes one, with a transactional.id of its own unless `configs` names one,
 * closed at once after the test if the test does not close it. `configs` adds
 * or replaces keys, such as another cluster's `bootstrap.servers`.
 *
 * @param {ProducerConfigs} [configs]
 * @returns {KafkaProducer<string, string>}
 */
function transactionalProducer(configs = {}) {
  return stringProducer({ ...clientConfigs(), 'transactional.id': freshName('txn'), ...configs });
}

/**
 * An admin client of `configs`, the run's broker by default, closed at once
 * after the test if the test does not close it.
 *
 * @param {AdminClientConfigs} [configs]
 * @returns {Admin}
 */
function adminClient(configs = clientConfigs()) {
  const admin = Admin.create(configs);
  openAdmins.add(admin);
  return admin;
}

/**
 * The error `future` fails with: the cause of the ExecutionError that its
 * get() rejects with. Fails when the future succeeds.
 *
 * @param {import('@confluentinc/kafka-javascript/common').KafkaFuture<any>} future
 * @returns {Promise<Error>}
 */
async function failureOf(future) {
  /** @type {unknown} */
  let value;
  try {
    value = await future.get();
  } catch (e) {
    assert.ok(e instanceof ExecutionError && e.cause instanceof Error, `an ExecutionError with a cause, not ${String(e)}`);
    return e.cause;
  }
  assert.fail(`the call succeeded with ${String(value)}`);
}

/**
 * Every record of `topic` that a new consumer reading at `isolation` gets
 * from the start, in each partition's order, once it has read `expected` of
 * them and nothing more comes for two seconds. `configs` makes the reader's
 * configuration from its group and extra keys: the module's `appConfigs` by
 * default, a cluster's own `appConfigs` for that cluster.
 *
 * @param {string} topic
 * @param {'read_committed' | 'read_uncommitted'} isolation
 * @param {number} expected
 * @param {(group: string, extra?: ConsumerConfigs) => ConsumerConfigs} [configs]
 * @returns {Promise<import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>[]>}
 */
async function readTopic(topic, isolation, expected, configs = appConfigs) {
  const reader = stringConsumer(configs(freshName('reader'), { 'isolation.level': isolation }));
  try {
    await reader.subscribe([topic]);
    /** @type {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>[]} */
    const read = [];
    await pollUntil(
      reader,
      () => read.length >= expected,
      (record) => void read.push(record),
      `${expected} records of ${topic} at ${isolation}`,
    );
    const quiet = Date.now() + 2000;
    while (Date.now() < quiet) for (const record of await reader.poll(200)) read.push(record);
    return read;
  } finally {
    await reader.close();
  }
}

/**
 * The end of `topic`'s partition `partition` for a reader at `isolation`: at
 * read_uncommitted the offset after its last record or marker, at
 * read_committed its last stable offset, which stops at the first record of
 * a transaction still open. `extra` adds or replaces the reader's keys, such
 * as another cluster's `bootstrap.servers`.
 *
 * @param {string} topic
 * @param {'read_committed' | 'read_uncommitted'} isolation
 * @param {number} [partition]
 * @param {ConsumerConfigs} [extra]
 * @returns {Promise<bigint>}
 */
async function endOffset(topic, isolation, partition = 0, extra = {}) {
  const reader = new KafkaConsumer({
    configs: { ...clientConfigs(), 'group.protocol': 'consumer', 'isolation.level': isolation, ...extra },
  });
  try {
    const end = (await reader.endOffsets([tp(topic, partition)])).get(tp(topic, partition));
    assert.ok(end !== null, `no end offset for ${topic}-${partition}`);
    return end;
  } finally {
    await reader.close();
  }
}

/**
 * Waits until `done()` holds, checking every 50 ms; fails when the deadline
 * passes first.
 *
 * @param {() => boolean} done
 * @param {string} what what `done()` waits for, for the failure's message
 */
async function waitUntil(done, what) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s`);
    await sleep(50);
  }
}

/**
 * A record as the broker holds it: its key, value and header values as UTF-8
 * strings, or null.
 *
 * @typedef {{ offset: number, key: string | null, value: string | null, headers: [string, string | null][] }} StoredRecord
 */

/**
 * Every data record of `topic`'s partition `partition`, from its start to
 * its high watermark, read from the partition's leader on the cluster
 * `bootstrap` names, the run's by default: what a reader that reads
 * uncommitted records sees, the records of aborted transactions included.
 *
 * @param {string} topic
 * @param {number} [partition]
 * @param {string} [bootstrap]
 * @returns {Promise<StoredRecord[]>}
 */
async function readPartition(topic, partition = 0, bootstrap = BOOTSTRAP) {
  const { partitions, brokers } = await topicMetadata(bootstrap, topic);
  const leader = partitions.find((each) => each.partition === partition)?.leader;
  const address = leader === undefined ? undefined : brokers.get(leader);
  assert.ok(address, `${topic}-${partition} has no leader`);
  const { records } = await fetchRecords(address, topic, partition);
  /** @param {Buffer | null} data */
  const text = (data) => (data === null ? null : data.toString());
  return records.map((record) => ({
    offset: record.offset,
    key: text(record.key),
    value: text(record.value),
    headers: record.headers.map(({ key, value }) => /** @type {[string, string | null]} */ ([key, text(value)])),
  }));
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
 * The value of the client's client-wide metric `name` of `group`, the one
 * tagged with the client id alone, or null when it has none: a consumer's
 * fetch manager metric by default, `producer-metrics` for a producer's.
 *
 * @param {KafkaConsumer<any, any> | KafkaProducer<any, any>} client
 * @param {string} name
 * @param {string} [group]
 * @returns {number | null}
 */
function metricValue(client, name, group = 'consumer-fetch-manager-metrics') {
  const found = [...client.metrics()].find(([metric]) => metric.name() === name && metric.group() === group && metric.tags().size === 1);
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
 * COORDINATOR_LOAD_IN_PROGRESS, after holding each for `delayMs`, when given,
 * so that the client's later requests go out before the failure comes back.
 * The test server's mock injector installs the interceptor on the brokers of
 * every cluster; it acts on `clientId` alone, and is removed after `body`.
 *
 * @template T
 * @param {{ handler: string, clientId: string, count: number, error: string, delayMs?: number }} failure
 * @param {() => Promise<T>} body
 * @returns {Promise<T>}
 */
function withFailingRequests({ handler, clientId, count, error, delayMs = 0 }, body) {
  const fail = `throw Errors.${error}.exception();`;
  return withRequestInterceptor('FailRequests', { handler, clientId, count }, delayMs > 0 ? `${hold(delayMs)}\n${fail}` : fail, body);
}

/**
 * Runs `body` while the brokers hold each of the next `count` requests that
 * KafkaApis's `handler`, such as handleProduceRequest, gets from the client
 * `clientId` for `delayMs` before handling it, as a broker that stalls does:
 * a client whose request timeout is shorter gives the request up and sends
 * it again, while the broker still handles the first one after the delay.
 * Like `withFailingRequests`, it acts on `clientId` alone, on the brokers of
 * every cluster, and is removed after `body`.
 *
 * @template T
 * @param {{ handler: string, clientId: string, count: number, delayMs: number }} delay
 * @param {() => Promise<T>} body
 * @returns {Promise<T>}
 */
function withSlowRequests({ handler, clientId, count, delayMs }, body) {
  return withRequestInterceptor('DelayRequests', { handler, clientId, count }, hold(delayMs), body);
}

/**
 * Java statements that hold the broker's request handler for `delayMs`.
 *
 * @param {number} delayMs
 */
function hold(delayMs) {
  return `long end = System.nanoTime() + ${delayMs}L * 1_000_000L;
                for (long left = end - System.nanoTime(); left > 0; left = end - System.nanoTime()) {
                    java.util.concurrent.locks.LockSupport.parkNanos(left);
                }`;
}

/**
 * Runs `body` with a mock interceptor of the class `name` on the brokers of
 * every cluster that runs the Java statements `action` on entering
 * KafkaApis's `handler`, for the next `count` requests from `clientId`.
 *
 * @template T
 * @param {string} name
 * @param {{ handler: string, clientId: string, count: number }} requests
 * @param {string} action
 * @param {() => Promise<T>} body
 * @returns {Promise<T>}
 */
function withRequestInterceptor(name, { handler, clientId, count }, action, body) {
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

public class ${name} implements MockInterceptor, Predicate<String> {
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
            Predicate<String> matches = (Predicate<String>) Interceptors.get(id);
            if (matches != null && matches.test(request.context().clientId())) {
                ${action}
            }
        }
    }
}
`;
  return withInterceptor(source, body);
}

/**
 * Runs `body` while the brokers learn of a new topic whose name starts with
 * `prefix` only `delayMs` after it was made, as busy brokers do: the
 * controller makes a topic and answers, and each broker hears of it on its
 * own. `brokerId` names the one that is late; without it, every broker is.
 *
 * @template T
 * @param {{ prefix: string, delayMs: number, brokerId?: number }} late
 * @param {() => Promise<T>} body
 * @returns {Promise<T>}
 */
function withLateTopics({ prefix, delayMs, brokerId }, body) {
  const source = `
package mockinterceptors;

import static net.bytebuddy.matcher.ElementMatchers.named;

import io.confluent.kafka.mockinjector.api.Interceptors;
import io.confluent.kafka.mockinjector.api.MockInterceptor;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.image.MetadataDelta;

public class LateTopics implements MockInterceptor {
    @Override
    public AgentBuilder configure(AgentBuilder builder, String registrationId) {
        return builder.type(named("kafka.server.metadata.BrokerMetadataPublisher"))
                .transform(Interceptors.advice(registrationId).advice(named("onMetadataUpdate"), Enter.class.getName()));
    }

    public static class Enter {
        @Advice.OnMethodEnter
        static void enter(@Advice.FieldValue("brokerId") int brokerId, @Advice.Argument(0) MetadataDelta delta) {
            boolean late = false;
            if (delta.topicsDelta() != null && ${brokerId === undefined ? 'true' : `brokerId == ${brokerId}`}) {
                for (Uuid id : delta.topicsDelta().createdTopicIds()) {
                    late = late || delta.topicsDelta().changedTopic(id).name().startsWith(${JSON.stringify(prefix)});
                }
            }
            if (late) {
                ${hold(delayMs)}
            }
        }
    }
}
`;
  return withInterceptor(source, body);
}

/**
 * Runs `body` with the mock interceptor that the Java `source` holds on the
 * brokers of every cluster.
 *
 * @template T
 * @param {string} source
 * @param {() => Promise<T>} body
 * @returns {Promise<T>}
 */
function withInterceptor(source, body) {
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
  const args = [JSON.stringify(configs), topic];
  if (maxRecords !== undefined) args.push(String(maxRecords));
  return startProcess('_use_case_app.js', args);
}

/**
 * The script `script` of test/integration run with `args` as a process of
 * its own, killed after the test if still running. `events` fills with what
 * it writes on stdout, one JSON object a line; `exited` settles with its exit
 * code.
 *
 * @param {string} script
 * @param {string[]} args
 */
function startProcess(script, args) {
  const child = spawn(process.execPath, [path.join(__dirname, script), ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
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
  adminClient,
  appConfigs,
  clientConfigs,
  committedOffset,
  endOffset,
  failureOf,
  freshName,
  knownIssue,
  metricValue,
  newTopic,
  nextBatch,
  pollUntil,
  produce,
  readPartition,
  readTopic,
  sleep,
  startApp,
  startProcess,
  stringConsumer,
  stringProducer,
  tp,
  track,
  transactionalProducer,
  useCaseTests,
  values,
  waitUntil,
  withCluster,
  withFailingRequests,
  withLateTopics,
  withSlowRequests,
};
