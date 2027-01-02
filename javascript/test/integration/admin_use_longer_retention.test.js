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

// Use case: an application is down for longer than its topics keep their
// records, while others go on writing them. A script keeps the records from
// expiring, and puts the topics' settings back once the application has
// caught up. It changes only the settings it is about, and first saves which
// values are the topic's own. Those are set again, while a setting that
// came from the broker is deleted, so that the topic follows the broker's
// default again when that changes. What a colleague changed on the topic
// meanwhile stays. The application misses nothing, and a topic that nobody
// thought of loses the records of the outage. Records also go by size: a
// topic with retention.bytes loses them however long retention.ms is, so
// the script lifts both.

const assert = require('node:assert/strict');

const { AlterConfigOp, ConfigEntry, NewTopic, OffsetSpec } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ConfigResource, ConfigResourceMap } = require('@confluentinc/kafka-javascript/common/config');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  newTopic,
  pollUntil,
  sleep,
  stringConsumer,
  stringProducer,
  tp,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/** @typedef {Record<string, Record<string, string | null>>} Settings by topic; null for a setting that comes from the broker */

useCaseTests('longer retention');
const it = SKIP_CLUSTER ? test.skip : test;

const RETENTION_MS = 4000;
/** Brokers that check often, and delete a segment of half a second's records at a time. */
const SERVER_PROPERTIES = {
  'log.retention.ms': String(RETENTION_MS),
  'log.retention.check.interval.ms': '300',
  'log.initial.task.delay.ms': '0',
  'log.roll.ms': '500',
};
const KEEP_ALL = { 'retention.ms': '-1', 'retention.bytes': '-1' };

/** @param {string} name */
function topicResource(name) {
  return new ConfigResource({ type: ConfigResource.Type.TOPIC, name });
}

/**
 * The settings `keys` that each of `topics` has of its own.
 *
 * @param {Admin} admin
 * @param {string[]} topics
 * @param {string[]} keys
 * @returns {Promise<Settings>}
 */
async function ownSettings(admin, topics, keys) {
  const configs = await admin.describeConfigs(topics.map(topicResource)).all().get();
  return Object.fromEntries(
    topics.map((topic) => {
      const own = keys.map((key) => {
        const entry = configs?.get(topicResource(topic))?.get(key);
        assert.ok(entry, `${topic} has no ${key}`);
        return [key, entry.source() === ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG ? entry.value() : null];
      });
      return [topic, Object.fromEntries(own)];
    }),
  );
}

/**
 * Gives each topic its settings, all in one call; null deletes the topic's
 * own value.
 *
 * @param {Admin} admin
 * @param {Settings} settings
 */
async function change(admin, settings) {
  const operations = Object.entries(settings).map(([topic, values]) => {
    const each = Object.entries(values).map(
      ([name, value]) =>
        new AlterConfigOp({
          configEntry: new ConfigEntry({ name, value: value ?? '' }),
          operationType: value === null ? AlterConfigOp.OpType.DELETE : AlterConfigOp.OpType.SET,
        }),
    );
    return /** @type {const} */ ([topicResource(topic), each]);
  });
  await admin.incrementalAlterConfigs(new ConfigResourceMap(operations)).all().get();
}

/**
 * Keeps all records of `topics`, and returns the settings to go back to as
 * JSON, which the script writes to a file: another run of it goes back.
 *
 * @param {Admin} admin
 * @param {string[]} topics
 * @param {Record<string, string>} [settings]
 */
async function keepRecords(admin, topics, settings = KEEP_ALL) {
  const before = await ownSettings(admin, topics, Object.keys(settings));
  await change(admin, Object.fromEntries(topics.map((topic) => [topic, settings])));
  return JSON.stringify(before);
}

/**
 * The offset of the oldest record that `topic` still has.
 *
 * @param {Admin} admin
 * @param {string} topic
 */
async function startOf(admin, topic) {
  const found = await admin
    .listOffsets(new TopicPartitionMap([[tp(topic), OffsetSpec.earliest()]]))
    .all()
    .get();
  return Number(found?.get(tp(topic))?.offset());
}

/**
 * Waits until `done()` holds, asking every 100 ms.
 *
 * @param {() => Promise<boolean>} done
 * @param {string} what
 */
async function until(done, what) {
  for (const deadline = Date.now() + 30_000; !(await done()); await sleep(100)) {
    assert.ok(Date.now() < deadline, `${what}: not within 30 s`);
  }
}

it(
  "an application misses no record of an outage longer than the topics' retention; afterwards one topic has its own retention again, the other follows the broker's default, also when that changes, and a colleague's setting is still there",
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const admin = adminClient(cluster.configs);
      const topic = (/** @type {string} */ name) => new NewTopic({ name, numPartitions: 1, replicationFactor: 1 });
      const own = topic('orders').configs({ 'retention.ms': String(RETENTION_MS) });
      await admin
        .createTopics([own, topic('payments'), topic('forgotten')])
        .all()
        .get();

      const producer = stringProducer(cluster.configs);
      let rounds = 0;
      let writing = true;
      const writer = (async () => {
        for (; writing; rounds++) {
          for (const name of ['orders', 'payments', 'forgotten']) {
            await producer.send(new ProducerRecord({ topic: name, key: null, value: `${rounds}` }));
          }
          await sleep(20);
        }
        await producer.flush();
      })();
      /** @type {Record<string, string[]>} */
      const read = { orders: [], payments: [] };
      /** @param {() => boolean} done */
      const runApp = async (done) => {
        const app = stringConsumer(cluster.appConfigs('billing'));
        await app.subscribe(Object.keys(read));
        await pollUntil(app, done, (record) => void read[record.topic]?.push(String(record.value)), 'the records of the application');
        await app.commitSync();
        await app.close();
      };
      const readAtLeast = (/** @type {number} */ count) => () => Object.values(read).every((values) => values.length >= count);
      try {
        await runApp(readAtLeast(20));
        const stopped = rounds;
        const saved = await keepRecords(admin, ['orders', 'payments']);
        assert.deepEqual(JSON.parse(saved), {
          orders: { 'retention.ms': String(RETENTION_MS), 'retention.bytes': null },
          payments: { 'retention.ms': null, 'retention.bytes': null },
        });
        await change(admin, { orders: { 'max.message.bytes': '2000000' } });
        await until(async () => (await startOf(admin, 'forgotten')) > stopped + 50, "the forgotten topic's records to expire");
        assert.deepEqual([await startOf(admin, 'orders'), await startOf(admin, 'payments')], [0, 0]);
        const lost = (await startOf(admin, 'forgotten')) - stopped;
        console.log(`down for ${rounds - stopped} records: the forgotten topic lost ${lost} of them already, the other two none`);

        // The records go on coming while the application catches up.
        await runApp(readAtLeast(rounds));
        writing = false;
        await writer;
        await runApp(readAtLeast(rounds));
        const all = Array.from({ length: rounds }, (_, i) => `${i}`);
        assert.deepEqual(read, { orders: all, payments: all }, 'each record once, and none missed');

        await change(admin, JSON.parse(saved));
        const keys = ['retention.ms', 'retention.bytes', 'max.message.bytes'];
        /** @type {Settings} */
        const wanted = {
          orders: { 'retention.ms': String(RETENTION_MS), 'retention.bytes': null, 'max.message.bytes': '2000000' },
          payments: { 'retention.ms': null, 'retention.bytes': null, 'max.message.bytes': null },
        };
        await until(async () => {
          const settings = await ownSettings(admin, ['orders', 'payments'], keys);
          return JSON.stringify(settings) === JSON.stringify(wanted);
        }, 'the settings from before');
        await until(
          async () => (await startOf(admin, 'orders')) > 0 && (await startOf(admin, 'payments')) > 0,
          'old records to expire again',
        );

        const allBrokers = new ConfigResource({ type: ConfigResource.Type.BROKER, name: '' });
        const longer = new ConfigEntry({ name: 'log.retention.ms', value: '7000' });
        await admin
          .incrementalAlterConfigs(
            new ConfigResourceMap([[allBrokers, [new AlterConfigOp({ configEntry: longer, operationType: AlterConfigOp.OpType.SET })]]]),
          )
          .all()
          .get();
        const both = ['orders', 'payments'].map(topicResource);
        await until(async () => {
          const configs = await admin.describeConfigs(both).all().get();
          const values = both.map((resource) => configs?.get(resource)?.get('retention.ms')?.value());
          return values.join() === `${RETENTION_MS},7000`;
        }, "payments to follow the brokers' new default, and orders not");
      } finally {
        writing = false;
        await writer;
      }
    }),
  TIMEOUT,
);

it(
  'two topics have a size limit: the one that is only given a longer retention.ms loses records during the outage, the one without a limit on size either keeps them all',
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const admin = adminClient(cluster.configs);
      const options = { bootstrap: cluster.bootstrap, configs: { 'retention.bytes': '2000', 'segment.ms': '100' } };
      const longer = await newTopic('longer', 1, options);
      const unlimited = await newTopic('unlimited', 1, options);
      assert.deepEqual(JSON.parse(await keepRecords(admin, [longer], { 'retention.ms': '-1' })), { [longer]: { 'retention.ms': null } });
      assert.deepEqual(JSON.parse(await keepRecords(admin, [unlimited])), {
        [unlimited]: { 'retention.ms': null, 'retention.bytes': '2000' },
      });
      const producer = stringProducer(cluster.configs);
      for (let i = 0; i < 20; i++) {
        for (const topic of [longer, unlimited]) {
          await (await producer.send(new ProducerRecord({ topic, key: null, value: `${i}`.padEnd(500) }))).get();
        }
        await sleep(110);
      }
      await until(async () => (await startOf(admin, longer)) >= 14, 'the topic over its size limit to lose records');
      const starts = [await startOf(admin, longer), await startOf(admin, unlimited)];
      console.log(`of 20 records of 500 bytes the topic limited to 2,000 bytes has lost ${starts[0]}, the other ${starts[1]}`);
      assert.equal(starts[1], 0);
    }),
  TIMEOUT,
);
