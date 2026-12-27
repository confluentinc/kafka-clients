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

// Use case: a web service writes an event for each request and answers only
// once Kafka has it. The handler awaits the record's future, not only send(),
// whose Promise means only that the producer took the record. The requests
// share one producer, as they should: records of requests that arrive
// together go to the broker together, a few requests to the broker for many
// HTTP requests. Each 201 names the partition and offset that hold the
// request's event. With Kafka down, the service answers 503 within a few
// seconds, never 201, and the client's retry succeeds once Kafka is back:
// each event lands once. A few seconds needs two settings: delivery.timeout.ms
// bounds a record the producer took, and max.block.ms bounds send() itself,
// which waits for the topic's metadata once the producer has lost it (no
// broker reachable), 60 s by default, as Java's does.

const assert = require('node:assert/strict');
const http = require('node:http');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  metricValue,
  newTopic,
  readPartition,
  sleep,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} Producer */
/** @typedef {{ id: string, status: number, body: { partition?: number, offset?: number, error?: string } }} Answer */

const it = useCaseTests('web request');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the web request use-case test that stops the broker: ${SKIP_CLUSTER}`);
const withOwnCluster = SKIP_CLUSTER ? test.skip : test;

/**
 * The handler of POST /orders/<id>: writes the body to `topic` under the key
 * <id>, and answers 201 with where Kafka stored it, or 503 with the name of
 * the error that kept it from Kafka.
 *
 * @param {Producer} producer
 * @param {string} topic
 * @param {string} id
 * @param {string} body
 * @param {http.ServerResponse} response
 */
async function answer(producer, topic, id, body, response) {
  try {
    const metadata = await (await producer.send(new ProducerRecord({ topic, key: id, value: body }))).get();
    response.writeHead(201, { 'content-type': 'application/json' });
    response.end(JSON.stringify({ partition: metadata.partition, offset: Number(metadata.offset) }));
  } catch (e) {
    // get() rejects with an ExecutionError whose cause is the producer's error.
    const error = e instanceof Error && e.cause instanceof Error ? e.cause : e;
    response.writeHead(503, { 'content-type': 'application/json' });
    response.end(JSON.stringify({ error: error instanceof Error ? error.name : String(error) }));
  }
}

/**
 * The service, listening on a free port of 127.0.0.1.
 *
 * @param {Producer} producer
 * @param {string} topic
 */
async function startService(producer, topic) {
  const server = http.createServer((request, response) => {
    let body = '';
    request.setEncoding('utf8');
    request.on('data', (/** @type {string} */ chunk) => {
      body += chunk;
    });
    request.on('end', () => void answer(producer, topic, (request.url ?? '').replace('/orders/', ''), body, response));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(undefined)));
  const { port } = /** @type {import('node:net').AddressInfo} */ (server.address());
  return {
    /**
     * A client's POST of order `id`.
     *
     * @param {string} id
     * @returns {Promise<Answer>}
     */
    post: async (id) => {
      const response = await fetch(`http://127.0.0.1:${port}/orders/${id}`, { method: 'POST', body: JSON.stringify({ id, total: 10 }) });
      return { id, status: response.status, body: /** @type {Answer['body']} */ (await response.json()) };
    },
    close: () =>
      new Promise((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve(undefined));
      }),
  };
}

it(
  '200 requests at once share one producer: each gets 201 only once Kafka has its event, at the partition and offset the answer names',
  async () => {
    const topic = await newTopic('orders', 3);
    const producer = stringProducer(clientConfigs());
    const service = await startService(producer, topic);
    try {
      const ids = Array.from({ length: 200 }, (_, i) => `order-${i}`);
      const answers = await Promise.all(ids.map((id) => service.post(id)));
      assert.deepEqual(
        answers.filter(({ status }) => status !== 201),
        [],
      );

      const stored = await Promise.all([0, 1, 2].map((partition) => readPartition(topic, partition)));
      assert.equal(stored.flat().length, ids.length, 'each event once');
      for (const { id, body } of answers) {
        const record = stored[body.partition ?? -1]?.find(({ offset }) => offset === body.offset);
        assert.deepEqual([record?.key, record?.value], [id, JSON.stringify({ id, total: 10 })], `the event at ${id}'s answer`);
      }
      // Requests that came together went to the broker together.
      const perRequest = metricValue(producer, 'records-per-request-avg', 'producer-metrics');
      assert.ok(perRequest !== null && perRequest > 1, `records-per-request-avg ${perRequest}`);
    } finally {
      await service.close();
      await producer.close();
    }
  },
  TIMEOUT,
);

withOwnCluster(
  'with Kafka down, requests get 503 within max.block.ms or delivery.timeout.ms, never 201; once Kafka is back the retries get 201 and each event lands once',
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      const producer = stringProducer({
        ...cluster.configs,
        'max.block.ms': 2000,
        'request.timeout.ms': 2000,
        'delivery.timeout.ms': 3000,
      });
      const service = await startService(producer, topic);
      try {
        assert.equal((await service.post('order-0')).status, 201);

        await cluster.stopBroker(0);
        const down = ['order-1', 'order-2', 'order-3'];
        const started = Date.now();
        const refused = await Promise.all(down.map((id) => service.post(id)));
        const waited = Date.now() - started;
        assert.deepEqual(
          refused.map(({ status, body }) => [status, body.error]),
          down.map(() => [503, 'TimeoutError']),
        );
        // max.block.ms if send() waited for metadata, delivery.timeout.ms if
        // the producer took the records, at most both.
        assert.ok(waited >= 1500 && waited < 2000 + 3000 + 5000, `the 503s came after ${waited} ms`);

        await cluster.startBroker(0);
        // The client retries each refused request until it gets 201.
        for (const id of down) {
          const deadline = Date.now() + DEADLINE_MS;
          for (;;) {
            const { status } = await service.post(id);
            if (status === 201) break;
            assert.ok(Date.now() < deadline, `${id} was not accepted within ${DEADLINE_MS / 1000} s of Kafka's return`);
            await sleep(500);
          }
        }
        assert.deepEqual(
          (await readPartition(topic, 0, cluster.bootstrap)).map(({ key }) => key),
          ['order-0', ...down],
        );
      } finally {
        await service.close();
        await producer.close();
      }
    }),
  TIMEOUT,
);
