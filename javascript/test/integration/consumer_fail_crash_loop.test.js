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

// Failure: one instance of the application keeps crashing, as a pod in a
// crash loop does: it starts, joins the group, handles a few records and is
// killed, again and again, without leaving the group. Each dead member keeps
// its partitions until its session times out, so their records wait that
// long; the other instance keeps working on its own meanwhile. In the end
// every record is handled, and the only repeats are records a killed
// instance handled after its last commit. With group.instance.id, the
// restarted instance is refused, with UnreleasedInstanceIdError, until the
// killed one's session runs out: the consumer group protocol hands an
// instance id over at once only after a clean leave. Java does the same.

const assert = require('node:assert/strict');

const { UnreleasedInstanceIdError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  newTopic,
  sleep,
  startApp,
  stringConsumer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} Consumer */
/** @typedef {import('@confluentinc/kafka-javascript/producer').ProducerConfigs} ProducerConfigs */
/** @typedef {{ value: string, partition: number, at: number, delayMs: number }} Handled */
/** @typedef {ReturnType<typeof startApp>} App */

useCaseTests('crash loop');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the crash loop use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/** The group's session timeout on the test's cluster. */
const SESSION_TIMEOUT_MS = 6000;
const SERVER_PROPERTIES = {
  'group.consumer.min.session.timeout.ms': String(SESSION_TIMEOUT_MS),
  'group.consumer.session.timeout.ms': String(SESSION_TIMEOUT_MS),
  'group.consumer.min.heartbeat.interval.ms': '1000',
  'group.consumer.heartbeat.interval.ms': '1000',
};

/**
 * Writes `p<partition>-<n>` to each partition of `topic` every 100 ms, n
 * counting up, until stopped.
 *
 * @param {string} topic
 * @param {number} partitions
 * @param {ProducerConfigs} configs
 */
function startStream(topic, partitions, configs) {
  const producer = new KafkaProducer({
    configs: { ...configs, acks: 'all', 'linger.ms': 5 },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  /** @type {string[]} */
  const sent = [];
  let running = true;
  const writing = (async () => {
    try {
      const futures = [];
      for (let n = 0; running; n++) {
        for (let partition = 0; partition < partitions; partition++) {
          const value = `p${partition}-${n}`;
          futures.push(await producer.send(new ProducerRecord({ topic, partition, key: null, value })));
          sent.push(value);
        }
        await sleep(100);
      }
      await producer.flush();
      for (const future of futures) await future.get();
    } finally {
      await producer.close();
    }
  })();
  return {
    sent,
    async stop() {
      running = false;
      await writing;
    },
  };
}

/**
 * Runs the application's loop on `consumer`, subscribed already, in the
 * background: it notes each record, and how long after its timestamp it
 * came, and commits after each poll's records.
 *
 * @param {Consumer} consumer
 */
function run(consumer) {
  /** @type {Handled[]} */
  const handled = [];
  /** @type {unknown} */
  let failure = null;
  let running = true;
  const loop = (async () => {
    while (running) {
      const records = await consumer.poll(100);
      for (const record of records) {
        const at = Date.now();
        handled.push({ value: String(record.value), partition: record.partition, at, delayMs: at - Number(record.timestamp) });
      }
      if (!records.isEmpty()) await consumer.commitSync();
    }
  })();
  loop.catch((/** @type {unknown} */ e) => {
    failure = e;
  });
  return {
    handled,
    /** Throws what stopped the loop, if anything did. */
    check() {
      if (failure !== null) throw failure;
    },
    async stop() {
      running = false;
      await loop;
      await consumer.close();
    },
  };
}

/**
 * Waits until `done()` holds, failing if an instance's loop stops first.
 *
 * @param {() => boolean} done
 * @param {string} what
 * @param {{ check(): void }[]} instances
 */
async function waitUntil(done, what, instances) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    for (const instance of instances) instance.check();
    assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s`);
    await sleep(50);
  }
}

/**
 * Starts a child-process instance of the application, waits until it has
 * handled a record and a little more, and kills it, as a crash does.
 *
 * @param {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} configs
 * @param {string} topic
 * @param {{ check(): void }[]} others the instances that must keep running
 */
async function crashAfterSomeRecords(configs, topic, others) {
  const app = startApp(configs, topic);
  await app.waitFor((e) => e.event === 'record', 'the restarted instance handling records');
  for (const other of others) other.check();
  await sleep(300);
  app.child.kill('SIGKILL');
  await app.exited;
  return app;
}

/**
 * The values `app` handled after its last commit.
 *
 * @param {App} app
 */
function uncommitted(app) {
  const last = app.events.map((e) => e.event).lastIndexOf('committed');
  return app.events.slice(last + 1).flatMap((e) => (e.event === 'record' ? [String(e.value)] : []));
}

/**
 * How often each value was handled, by any of them.
 *
 * @param {Handled[]} handled by instances in this process
 * @param {App[]} apps
 */
function handledCounts(handled, apps) {
  /** @type {Map<string, number>} */
  const counts = new Map();
  const values = [
    ...handled.map((each) => each.value),
    ...apps.flatMap((app) => app.events.flatMap((e) => (e.event === 'record' ? [String(e.value)] : []))),
  ];
  for (const value of values) counts.set(value, (counts.get(value) ?? 0) + 1);
  return counts;
}

/**
 * The longest gap between consecutive records `handled` within [from, to].
 *
 * @param {Handled[]} handled
 * @param {number} from
 * @param {number} to
 */
function longestGap(handled, from, to) {
  const times = [from, ...handled.map((each) => each.at).filter((at) => at > from && at < to), to];
  return Math.max(...times.slice(1).map((at, i) => at - times[i]));
}

/**
 * Asserts that `handled` holds each partition's records in the order they
 * were written: `p<partition>-<n>` with n rising.
 *
 * @param {Handled[]} handled
 * @param {string} who
 */
function assertInOrder(handled, who) {
  /** @type {Map<number, number>} */
  const last = new Map();
  for (const { value, partition } of handled) {
    const n = Number(value.split('-')[1]);
    assert.ok(n > (last.get(partition) ?? -1), `${who}: ${value} after p${partition}-${last.get(partition)}`);
    last.set(partition, n);
  }
}

it(
  'one of two instances crashes three times in a row: the other keeps handling its partitions throughout, the dead members partitions wait for their session timeout, and every record is handled; only those a killed instance had not committed repeat',
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const topic = await newTopic('events', 4, { bootstrap: cluster.bootstrap });
      const group = freshName('group');
      const stream = startStream(topic, 4, cluster.configs);
      const consumer = stringConsumer(cluster.appConfigs(group));
      await consumer.subscribe({ topics: [topic] });
      const healthy = run(consumer);
      await waitUntil(() => healthy.handled.length >= 20, 'the healthy instance at work', [healthy]);

      const crashLoopFrom = Date.now();
      /** @type {App[]} */
      const crashed = [];
      for (let i = 0; i < 3; i++) crashed.push(await crashAfterSomeRecords(cluster.appConfigs(group), topic, [healthy]));
      const crashLoopTo = Date.now();
      await stream.stop();
      await waitUntil(() => stream.sent.every((value) => handledCounts(healthy.handled, crashed).has(value)), 'every record handled', [
        healthy,
      ]);
      await healthy.stop();

      const counts = handledCounts(healthy.handled, crashed);
      const repeats = [...counts].filter(([, n]) => n > 1).map(([value]) => value);
      const mayRepeat = new Set(crashed.flatMap(uncommitted));
      assert.deepEqual(
        repeats.filter((value) => !mayRepeat.has(value)),
        [],
        'only records a killed instance had not committed repeat',
      );
      assertInOrder(healthy.handled, 'the healthy instance');
      const gap = longestGap(healthy.handled, crashLoopFrom, crashLoopTo);
      assert.ok(gap < SESSION_TIMEOUT_MS, `the healthy instance went ${gap} ms without a record during the crash loop`);
      const slowest = Math.max(...healthy.handled.map((each) => each.delayMs));
      assert.ok(slowest >= SESSION_TIMEOUT_MS - 2000, `the dead members' records waited for their session timeout: ${slowest} ms at most`);
      assert.ok(slowest < SESSION_TIMEOUT_MS + 15_000, `but not much longer: ${slowest} ms`);
    }),
  TIMEOUT,
);

it(
  'with group.instance.id, the killed instance restarted at once is refused with UnreleasedInstanceIdError until its old session runs out, then joins; the other instance works meanwhile and nothing is lost',
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const topic = await newTopic('events', 2, { bootstrap: cluster.bootstrap });
      const group = freshName('group');
      const stream = startStream(topic, 2, cluster.configs);
      const consumer0 = stringConsumer(cluster.appConfigs(group, { 'group.instance.id': 'app-0' }));
      await consumer0.subscribe({ topics: [topic] });
      const app0 = run(consumer0);
      await waitUntil(() => app0.handled.length >= 10, 'app-0 at work', [app0]);

      const killed = await crashAfterSomeRecords(cluster.appConfigs(group, { 'group.instance.id': 'app-1' }), topic, [app0]);
      const killedAt = Date.now();

      // Restarted at once, as a pod is, and again each second while refused.
      /** @type {unknown[]} */
      const refusals = [];
      /** @type {Consumer | null} */
      let restarted = null;
      while (restarted === null) {
        app0.check();
        assert.ok(Date.now() - killedAt < DEADLINE_MS, `app-1 not back within ${DEADLINE_MS / 1000} s`);
        const attempt = stringConsumer(cluster.appConfigs(group, { 'group.instance.id': 'app-1' }));
        await attempt.subscribe({ topics: [topic] });
        try {
          while (attempt.assignment().size === 0) {
            assert.ok(Date.now() - killedAt < DEADLINE_MS, `app-1 got no partition within ${DEADLINE_MS / 1000} s`);
            for (const record of await attempt.poll(100)) assert.fail(`a record before any assignment: ${record.value}`);
          }
          restarted = attempt;
        } catch (e) {
          if (!(e instanceof UnreleasedInstanceIdError)) throw e;
          refusals.push(e);
          await attempt.close();
          await sleep(1000);
        }
      }
      const backAfterMs = Date.now() - killedAt;
      const app1 = run(restarted);
      await stream.stop();
      await waitUntil(
        () => stream.sent.every((value) => handledCounts([...app0.handled, ...app1.handled], [killed]).has(value)),
        'every record handled',
        [app0, app1],
      );
      await app0.stop();
      await app1.stop();

      assert.ok(refusals.length > 0, 'refused at first');
      const [first] = refusals;
      assert.ok(first instanceof UnreleasedInstanceIdError);
      assert.match(
        first.message,
        /^Static member \S+ with instance id app-1 cannot join the group because the instance id is owned by \S+ member\.$/,
      );
      assert.ok(backAfterMs >= SESSION_TIMEOUT_MS - 2000, `back ${backAfterMs} ms after the kill: not before the old session ran out`);
      assert.ok(backAfterMs < SESSION_TIMEOUT_MS + 15_000, `back ${backAfterMs} ms after the kill`);
      const gap = longestGap(app0.handled, killedAt, killedAt + backAfterMs);
      assert.ok(gap < SESSION_TIMEOUT_MS, `app-0 went ${gap} ms without a record while app-1 was out`);
      const counts = handledCounts([...app0.handled, ...app1.handled], [killed]);
      const repeats = [...counts].filter(([, n]) => n > 1).map(([value]) => value);
      const mayRepeat = new Set(uncommitted(killed));
      assert.deepEqual(
        repeats.filter((value) => !mayRepeat.has(value)),
        [],
        'only records the killed instance had not committed repeat',
      );
      assertInOrder(app0.handled, 'app-0');
      assertInOrder(app1.handled, 'app-1');
    }),
  TIMEOUT,
);
