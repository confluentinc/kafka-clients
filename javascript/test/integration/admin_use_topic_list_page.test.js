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

// Use case: a web page lists all topics of a cluster, 300 here, with their
// partitions and replicas, the settings each has of its own, how many
// records it holds and the disk space it takes. The server makes one call of
// each kind for all topics; that gives the same rows as asking topic by
// topic, and sooner. Topics come and go while the page loads. So the page
// reads each topic's own result, because all() would fail for one that has
// gone, and gives its calls a short limit: the offsets of a topic deleted at
// that very moment are asked for until the limit, 60 seconds by default, in
// Java's client too. Results hold Maps and BigInts, which JSON turns into {}
// or refuses, so the page is built of plain rows. While a broker is down the
// page still comes: it says which topics have a partition without a leader,
// and does not ask for the offsets there, a call that would wait as well.

const assert = require('node:assert/strict');
const http = require('node:http');

const { ConfigEntry, NewTopic, OffsetSpec } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ConfigResource } = require('@confluentinc/kafka-javascript/common/config');
const { TimeoutError, UnknownTopicOrPartitionError } = require('@confluentinc/kafka-javascript/common/errors');
const { SKIP_CLUSTER, TIMEOUT, adminClient, produce, sleep, tp, useCaseTests, values, withCluster } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/**
 * A row of the page. `offline` counts the partitions without a leader;
 * `records` is null when it cannot be known; `bytes` is the size of the
 * topic's replicas on the brokers that answered.
 *
 * @typedef {{
 *   name: string, partitions: number, replicas: number, offline: number,
 *   records: number | null, bytes: number, settings: Record<string, string | null>,
 * }} Row
 */
/**
 * @template T
 * @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<T>} KafkaFuture
 */

useCaseTests('topic list page');
const it = SKIP_CLUSTER ? test.skip : test;

/** How long the page waits for each call. */
const LIMIT_MS = 3000;
const LIMITS = { 'default.api.timeout.ms': LIMIT_MS, 'request.timeout.ms': 2000 };

/** @param {string} name */
function topicResource(name) {
  return new ConfigResource({ type: ConfigResource.Type.TOPIC, name });
}

/**
 * The value of `future`, or null when its topic has been deleted or no
 * broker answered in time.
 *
 * @template T
 * @param {KafkaFuture<T> | null | undefined} future
 * @returns {Promise<T | null>}
 */
async function orNull(future) {
  try {
    return (await future?.get()) ?? null;
  } catch (e) {
    if (e instanceof Error && (e.cause instanceof UnknownTopicOrPartitionError || e.cause instanceof TimeoutError)) return null;
    throw e;
  }
}

/**
 * The rows of `names`, from one call of each kind for all of them. A topic
 * that has gone has no row.
 *
 * @param {Admin} admin
 * @param {string[]} names
 * @returns {Promise<Row[]>}
 */
async function rowsOf(admin, names) {
  const sizes = bytesByTopic(admin);
  const configs = admin.describeConfigs(names.map(topicResource)).values();
  /** @type {Map<string, import('@confluentinc/kafka-javascript/admin').TopicDescription>} */
  const topics = new Map();
  for (const [name, future] of admin.describeTopics(names).topicNameValues() ?? []) {
    const topic = await orNull(future);
    if (topic) topics.set(name, topic);
  }
  const online = [...topics].flatMap(([name, { partitions }]) =>
    partitions.filter((info) => info.leader()).map((info) => tp(name, info.partition())),
  );
  const [starts, ends] = /** @type {const} */ ([OffsetSpec.earliest(), OffsetSpec.latest()]).map((spec) =>
    admin.listOffsets(new TopicPartitionMap(online.map((partition) => /** @type {const} */ ([partition, spec])))),
  );
  /** @type {Row[]} */
  const rows = [];
  for (const [name, { partitions }] of topics) {
    const config = await orNull(configs.get(topicResource(name)));
    if (!config) continue;
    /** @type {number | null} */
    let records = 0;
    for (const info of partitions) {
      const partition = tp(name, info.partition());
      const start = info.leader() && (await orNull(starts?.partitionResult(partition)));
      const end = info.leader() && (await orNull(ends?.partitionResult(partition)));
      records = start && end && records !== null ? records + Number(end.offset() - start.offset()) : null;
    }
    const own = config.entries().filter((entry) => entry.source() === ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG);
    rows.push({
      name,
      partitions: partitions.length,
      replicas: partitions[0]?.replicas().length ?? 0,
      offline: partitions.filter((info) => !info.leader()).length,
      records,
      bytes: (await sizes).get(name) ?? 0,
      settings: Object.fromEntries(own.map((entry) => [entry.name(), entry.value()])),
    });
  }
  return rows.sort((a, b) => (a.name < b.name ? -1 : 1));
}

/**
 * The bytes that each topic's replicas take on the brokers that answer.
 *
 * @param {Admin} admin
 */
async function bytesByTopic(admin) {
  /** @type {Map<string | null, number>} */
  const bytes = new Map();
  const brokers = ((await admin.describeCluster().nodes().get()) ?? []).map((node) => node.id);
  for (const dirs of admin.describeLogDirs(brokers).descriptions().values()) {
    for (const dir of (await orNull(dirs))?.values() ?? []) {
      for (const [{ topic }, replica] of dir.replicaInfos) bytes.set(topic, (bytes.get(topic) ?? 0) + Number(replica.size()));
    }
  }
  return bytes;
}

/**
 * Serves the page of `admin`'s cluster while `body` runs, which gets a
 * function that loads it as a browser does.
 *
 * @param {Admin} admin
 * @param {(load: () => Promise<{ status: number, rows: Row[], ms: number }>) => Promise<void>} body
 */
async function withPage(admin, body) {
  const server = http.createServer((_request, response) => {
    const rows = async () => rowsOf(admin, [...((await admin.listTopics().names().get()) ?? [])]);
    void rows().then(
      (found) => response.setHeader('content-type', 'application/json').end(JSON.stringify(found)),
      (/** @type {Error} */ e) => response.writeHead(500).end(JSON.stringify(`${e.name}: ${e.message}`)),
    );
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(null)));
  const { port } = /** @type {import('node:net').AddressInfo} */ (server.address());
  try {
    await body(async () => {
      const started = Date.now();
      const response = await fetch(`http://127.0.0.1:${port}/`);
      const rows = /** @type {Row[]} */ (await response.json());
      return { status: response.status, rows, ms: Date.now() - started };
    });
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
}

/**
 * Creates `topics` and waits until the brokers list them all.
 *
 * @param {Admin} admin
 * @param {NewTopic[]} topics
 */
async function create(admin, topics) {
  await admin.createTopics(topics).all().get();
  for (const deadline = Date.now() + 10_000; ; await sleep(50)) {
    const names = await admin.listTopics().names().get();
    if (topics.every((topic) => names?.has(topic.name()))) return;
    assert.ok(Date.now() < deadline, 'the new topics are not listed after 10 s');
  }
}

/** @param {number} i */
function nameOf(i) {
  return `topic-${String(i).padStart(3, '0')}`;
}

it(
  'four browsers reload the page of 300 topics while other topics are created and deleted: each answer has all 300 with the right values, as asking topic by topic gives them',
  () =>
    withCluster({ brokers: 2 }, async (cluster) => {
      const admin = adminClient({ ...cluster.configs, ...LIMITS });
      const count = 300;
      const topics = Array.from({ length: count }, (_, i) => {
        const topic = new NewTopic({ name: nameOf(i), numPartitions: 1 + (i % 3), replicationFactor: 1 + (i % 2) });
        return i % 10 === 0 ? topic.configs({ 'retention.ms': `${3_600_000 + i}`, 'max.message.bytes': '2000000' }) : topic;
      });
      await create(admin, topics);
      // Every 25th topic gets i + 1 records of 1,000 bytes in partition 0.
      for (let i = 0; i < count; i += 25) await produce(nameOf(i), values('v'.repeat(1000), i + 1), cluster.configs);
      const wanted = topics.map((topic, i) => ({
        name: topic.name(),
        partitions: topic.numPartitions(),
        replicas: topic.replicationFactor(),
        offline: 0,
        records: i % 25 === 0 ? i + 1 : 0,
        settings: Object.fromEntries(topic.configs() ?? []),
      }));

      let stop = false;
      let made = 0;
      const others = (async () => {
        while (!stop) {
          const names = Array.from({ length: 5 }, () => `temporary-${made++}`);
          await admin
            .createTopics(names.map((name) => new NewTopic({ name, numPartitions: 2, replicationFactor: 2 })))
            .all()
            .get();
          await sleep(5);
          await admin.deleteTopics(names).all().get();
        }
      })();
      try {
        await withPage(admin, async (load) => {
          /** @type {number[]} */
          const times = [];
          let gone = 0;
          const browser = async () => {
            for (let i = 0; i < 5; i++) {
              const { status, rows, ms } = await load();
              assert.equal(status, 200, JSON.stringify(rows));
              times.push(ms);
              gone += rows.filter((row) => row.name.startsWith('temporary-')).length;
              const ours = rows.filter((row) => row.name.startsWith('topic-'));
              assert.deepEqual(
                ours.map(({ bytes: _bytes, ...row }) => row),
                wanted,
              );
              ours.forEach(({ bytes, replicas, name }, topic) => {
                const data = topic % 25 === 0 ? (topic + 1) * 1000 * replicas : 0;
                assert.ok(bytes >= data && bytes <= data * 1.2 + 200, `${name}: ${bytes} bytes for ${data} of data`);
              });
            }
          };
          await Promise.all([browser(), browser(), browser(), browser()]);
          console.log(
            `${times.length} loads of 300 topics: ${Math.min(...times)} to ${Math.max(...times)} ms; ${made} temporary topics came and went, ${gone} rows show one`,
          );
        });
      } finally {
        stop = true;
        await others;
      }

      const names = topics.map((topic) => topic.name());
      /** @param {() => Promise<Row[]>} ask */
      const timed = async (ask) => {
        const started = Date.now();
        return { rows: await ask(), ms: Date.now() - started };
      };
      const together = await timed(() => rowsOf(admin, names));
      const atOnce = await timed(async () => (await Promise.all(names.map((name) => rowsOf(admin, [name])))).flat());
      const oneByOne = await timed(async () => {
        const rows = [];
        for (const name of names) rows.push(...(await rowsOf(admin, [name])));
        return rows;
      });
      console.log(`all together ${together.ms} ms, topic by topic: at once ${atOnce.ms} ms, one after another ${oneByOne.ms} ms`);
      assert.deepEqual(atOnce.rows, together.rows);
      assert.deepEqual(oneByOne.rows, together.rows);

      // What a page that sends the results as they are would get.
      const described = await admin.describeTopics(names).allTopicNames()?.get();
      assert.equal(described?.size, count);
      assert.equal(JSON.stringify(described), '{}');
      const end = await admin
        .listOffsets(new TopicPartitionMap([[tp(nameOf(0)), OffsetSpec.latest()]]))
        .partitionResult(tp(nameOf(0)))
        .get();
      assert.throws(() => JSON.stringify({ end: end?.offset() }), TypeError);
    }),
  TIMEOUT,
);

it(
  'a broker stops and comes back while the page is reloaded: it lists every topic each time, says which have a partition without a leader, and shows their records again afterwards',
  () =>
    withCluster({ brokers: 3 }, async (cluster) => {
      const admin = adminClient({ ...cluster.configs, ...LIMITS });
      const single = Array.from({ length: 30 }, (_, i) => new NewTopic({ name: `single-${i}`, numPartitions: 1, replicationFactor: 1 }));
      const triple = Array.from({ length: 30 }, (_, i) => new NewTopic({ name: `triple-${i}`, numPartitions: 1, replicationFactor: 3 }));
      const topics = [...single, ...triple];
      await create(admin, topics);
      for (const topic of topics) await produce(topic.name(), values('v', 3), cluster.configs);
      const described = await admin
        .describeTopics(topics.map((topic) => topic.name()))
        .allTopicNames()
        ?.get();
      const down = 1;
      const affected = single.map((topic) => topic.name()).filter((name) => described?.get(name)?.partitions[0]?.leader()?.id === down);
      assert.ok(affected.length >= 5, `${affected.length} of 30 topics have their only replica on broker ${down}`);

      await withPage(admin, async (load) => {
        let longest = 0;
        let loads = 0;
        /**
         * Reloads the page until the topics without a leader are `wanted`.
         *
         * @param {string[]} wanted
         */
        const reloadUntilOffline = async (wanted) => {
          for (const deadline = Date.now() + 60_000; ; await sleep(100)) {
            const { status, rows, ms } = await load();
            longest = Math.max(longest, ms);
            loads++;
            assert.equal(status, 200, JSON.stringify(rows));
            assert.equal(rows.length, topics.length, 'every topic is listed');
            const offline = rows.filter((row) => row.offline > 0);
            assert.ok(offline.every((row) => row.records === null && affected.includes(row.name)));
            const rest = rows.filter((row) => row.offline === 0);
            if (offline.length === wanted.length && rest.every((row) => row.records === 3)) return ms;
            assert.ok(Date.now() < deadline, `${offline.length} topics offline and not ${wanted.length} after 60 s`);
          }
        };
        await reloadUntilOffline([]);
        await Promise.all([cluster.stopBroker(down), reloadUntilOffline(affected)]);
        const whileDown = await reloadUntilOffline(affected);
        await Promise.all([cluster.startBroker(down), reloadUntilOffline([])]);
        console.log(
          `${affected.length} topics were offline; ${loads} loads, the longest ${longest} ms, one while the broker was down ${whileDown} ms`,
        );
        assert.ok(longest < 3 * LIMIT_MS, `a load took ${longest} ms`);
        assert.ok(whileDown < LIMIT_MS, 'the page does not wait for the missing leaders');
      });
    }),
  TIMEOUT,
);
