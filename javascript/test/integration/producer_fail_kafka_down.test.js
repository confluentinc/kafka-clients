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

// Failure: Kafka is down. At the application's start, its first send()
// waits max.block.ms for the topic's metadata, and the record fails with
// Java's TimeoutError, "Topic <name> not present in metadata after <ms>
// ms."; the application sends it again later, and once Kafka is up it lands.
// During a short outage nothing is lost: the records already accepted wait
// in the producer and go once Kafka is back, and once no broker is
// reachable, send() itself waits for Kafka, up to max.block.ms, as Java's
// does, so the application is held back rather than failed. A long outage
// fails each waiting record once, with TimeoutError, after
// delivery.timeout.ms (accepted records) or max.block.ms (sends that waited
// for metadata); the producer is not broken: once Kafka is back, later
// sends deliver. The cluster is the test's own, of one broker, stopped and
// started again.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { SKIP, SKIP_CLUSTER, TIMEOUT, newTopic, readPartition, sleep, stringProducer, useCaseTests, withCluster } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} Producer */

useCaseTests('Kafka down');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the Kafka down use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/**
 * The delivery error of the record `future` is for.
 *
 * @param {import('@confluentinc/kafka-javascript/common').KafkaFuture<unknown>} future
 * @returns {Promise<unknown>}
 */
async function deliveryError(future) {
  try {
    await future.get();
    return null;
  } catch (e) {
    assert.ok(e instanceof ExecutionError, String(e));
    return e.cause;
  }
}

it(
  'Kafka down at the start: the first send() resolves after max.block.ms with a record failed with TimeoutError; sent again once Kafka is up, the record lands once',
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      await cluster.stopBroker(0);
      const producer = stringProducer({ ...cluster.configs, 'max.block.ms': 3000 });
      const record = new ProducerRecord({ topic, key: 'order-1', value: 'created' });
      const started = Date.now();
      const failed = await producer.send(record);
      const waited = Date.now() - started;
      assert.ok(waited >= 2900 && waited < 8000, `send() resolved after ${waited} ms`);
      const error = await deliveryError(failed);
      assert.ok(error instanceof TimeoutError, String(error));
      assert.equal(error.message, `Topic ${topic} not present in metadata after 3000 ms.`);

      await cluster.startBroker(0);
      await (await producer.send(record)).get();
      await producer.close();
      assert.deepEqual(
        (await readPartition(topic, 0, cluster.bootstrap)).map(({ value }) => value),
        ['created'],
      );
    }),
  TIMEOUT,
);

it(
  'a short outage: the records accepted before it wait and land once Kafka is back, send() waits for Kafka rather than failing, and nothing is lost or repeated',
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      const producer = stringProducer({ ...cluster.configs, 'max.block.ms': 60000 });
      /** @type {Error[]} */
      const failures = [];
      /** @param {{ exception: Error | null }} outcome */
      const callback = ({ exception }) => {
        if (exception) failures.push(exception);
      };
      let sent = 0;
      let longest = 0;
      let writing = true;
      const writer = (async () => {
        while (writing) {
          const before = Date.now();
          await producer.send({ record: new ProducerRecord({ topic, value: `event-${sent++}` }), callback });
          longest = Math.max(longest, Date.now() - before);
          await sleep(10);
        }
      })();
      await sleep(1000);
      await cluster.stopBroker(0);
      await sleep(5000);
      await cluster.startBroker(0);
      await sleep(1000);
      writing = false;
      await writer;
      await producer.flush();
      await producer.close();

      assert.deepEqual(failures, []);
      assert.ok(longest >= 2000, `the longest send() took ${longest} ms`);
      assert.deepEqual(
        (await readPartition(topic, 0, cluster.bootstrap)).map(({ value }) => value),
        Array.from({ length: sent }, (_, i) => `event-${i}`),
      );
    }),
  TIMEOUT,
);

it(
  'a long outage: each waiting record fails once with TimeoutError, after delivery.timeout.ms or max.block.ms; once Kafka is back, later sends deliver',
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      const producer = stringProducer({
        ...cluster.configs,
        'max.block.ms': 3000,
        'request.timeout.ms': 2000,
        'delivery.timeout.ms': 5000,
      });
      await (await producer.send(new ProducerRecord({ topic, value: 'before' }))).get();
      await cluster.stopBroker(0);

      /** @type {(Error | null)[][]} */
      const calls = Array.from({ length: 10 }, () => []);
      const futures = [];
      for (let i = 0; i < 10; i++) {
        futures.push(
          await producer.send({
            record: new ProducerRecord({ topic, value: `during-${i}` }),
            callback: ({ exception }) => void calls[i].push(exception),
          }),
        );
      }
      const errors = await Promise.all(futures.map(deliveryError));
      assert.deepEqual(
        calls.map((each) => each.length),
        calls.map(() => 1),
        'each callback once',
      );
      for (const [i, error] of errors.entries()) {
        assert.ok(error instanceof TimeoutError, `during-${i}: ${String(error)}`);
        assert.equal(calls[i][0], error);
        assert.match(
          error.message,
          new RegExp(
            `^(Expiring \\d+ record\\(s\\) for ${topic}-0:\\d+ ms has passed since batch creation|Topic ${topic} not present in metadata after 3000 ms\\.)`,
          ),
        );
      }

      await cluster.startBroker(0);
      await (await producer.send(new ProducerRecord({ topic, value: 'after' }))).get();
      await producer.close();
      assert.deepEqual(
        (await readPartition(topic, 0, cluster.bootstrap)).map(({ value }) => value),
        ['before', 'after'],
      );
    }),
  TIMEOUT,
);
