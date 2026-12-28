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

// Use case: a producing service is watched by its platform. It serves its
// producer's metrics on GET /metrics, in Prometheus' text format, as its
// dashboards and alerts read them, and answers GET /health, which a load
// balancer or Kubernetes asks: 200 while its latest delivery succeeded, 503
// with the error once one failed. The metrics are Java's, by name and
// meaning: record-send-total counts the records sent, record-error-total
// those that failed, per client and per topic, buffer-available-bytes the
// free part of buffer.memory, request-latency-avg the produce round trip.
// With Kafka down, the health check turns red within delivery.timeout.ms or
// max.block.ms, record-error-total counts each failed record, and the check
// turns green again with the first delivery once Kafka is back. Two checks
// are known issues, which knownIssue() expects to fail until the core
// changes: metrics() lacks Java's network metrics
// (connection-count, outgoing-byte-total, ...), which the core does not
// register yet (the .NET binding records the gap; this client's metrics()
// documentation does not say it), and record-error-total counts no record
// that fails inside send() (design/current/producer/DECISIONS.md, entry 31).

const assert = require('node:assert/strict');
const http = require('node:http');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  freshName,
  knownIssue,
  newTopic,
  sleep,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} Producer */
/** @typedef {import('@confluentinc/kafka-javascript/producer').Callback} Callback */

const it = useCaseTests('health and metrics');
if (SKIP_CLUSTER) console.log(`skipping the health and metrics use-case test that stops Kafka: ${SKIP_CLUSTER}`);
const withOwnCluster = SKIP_CLUSTER ? test.skip : test;

/**
 * The service's monitoring: GET /metrics answers each producer metric with a
 * finite value as a Prometheus sample, named kafka_<group>_<name> with its
 * tags as labels, and GET /health answers 200 while the latest delivery
 * succeeded, else 503 with its error. `callback` is the one the service gives
 * each send().
 *
 * @param {Producer} producer
 */
async function startMonitoring(producer) {
  const health = { ok: true, error: '' };
  const server = http.createServer((request, response) => {
    if (request.url === '/metrics') {
      const lines = [];
      for (const [name, metric] of producer.metrics()) {
        const value = Number(metric.metricValue());
        if (!Number.isFinite(value)) continue;
        const labels = [...name.tags()].map(([key, tag]) => `${key.replace(/-/g, '_')}="${tag}"`).join(',');
        lines.push(`kafka_${name.group()}_${name.name()}`.replace(/-/g, '_') + `{${labels}} ${value}`);
      }
      response.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' }).end(`${lines.join('\n')}\n`);
    } else if (request.url === '/health') {
      response.writeHead(health.ok ? 200 : 503).end(health.ok ? 'ok' : health.error);
    } else {
      response.writeHead(404).end();
    }
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(undefined)));
  const address = server.address();
  assert.ok(address !== null && typeof address === 'object');
  const url = `http://127.0.0.1:${address.port}`;
  /** @param {Parameters<Callback>[0]} completion */
  const callback = ({ exception }) => {
    health.ok = exception === null;
    health.error = exception === null ? '' : `${exception.name}: ${exception.message}`;
  };
  return {
    callback,
    /** The samples /metrics answers, by name and labels. */
    async scrape() {
      const text = await (await fetch(`${url}/metrics`)).text();
      /** @type {Map<string, number>} */
      const samples = new Map();
      for (const line of text.trim().split('\n')) {
        const at = line.lastIndexOf(' ');
        samples.set(line.slice(0, at), Number(line.slice(at + 1)));
      }
      return samples;
    },
    async health() {
      const response = await fetch(`${url}/health`);
      return { status: response.status, body: await response.text() };
    },
    close: () => server.close(),
  };
}

/**
 * The sample `name` of the producer `clientId`, of `topic` when given.
 *
 * @param {Map<string, number>} samples
 * @param {string} name
 * @param {string} clientId
 * @param {string} [topic]
 */
function sample(samples, name, clientId, topic) {
  const labels = topic === undefined ? `client_id="${clientId}"` : `client_id="${clientId}",topic="${topic}"`;
  const group = topic === undefined ? 'producer_metrics' : 'producer_topic_metrics';
  const value = samples.get(`kafka_${group}_${name}{${labels}}`);
  assert.ok(value !== undefined, `no sample ${name} {${labels}}`);
  return value;
}

it(
  "/metrics shows what happened, by Java's names: 500 records sent, none failed, per client and per topic, the buffer free again, a produce round trip measured",
  async () => {
    const topic = await newTopic('payments', 3);
    const clientId = freshName('payments-service');
    const bufferMemory = 8 * 1024 * 1024;
    const producer = stringProducer({ ...clientConfigs(), 'client.id': clientId, 'buffer.memory': bufferMemory });
    const monitoring = await startMonitoring(producer);
    try {
      for (let i = 0; i < 500; i++)
        await producer.send({
          record: new ProducerRecord({ topic, key: `payment-${i}`, value: `amount=${i}` }),
          callback: monitoring.callback,
        });
      await producer.flush();
      assert.deepEqual(await monitoring.health(), { status: 200, body: 'ok' });

      const samples = await monitoring.scrape();
      assert.equal(sample(samples, 'record_send_total', clientId), 500);
      assert.equal(sample(samples, 'record_error_total', clientId), 0);
      assert.equal(sample(samples, 'record_send_total', clientId, topic), 500);
      assert.equal(sample(samples, 'record_error_total', clientId, topic), 0);
      assert.ok(sample(samples, 'byte_total', clientId, topic) > 500 * 'amount=0'.length, 'byte-total');
      assert.equal(sample(samples, 'buffer_total_bytes', clientId), bufferMemory);
      assert.equal(sample(samples, 'buffer_available_bytes', clientId), bufferMemory, 'all of buffer.memory is free after flush()');
      assert.ok(sample(samples, 'request_latency_avg', clientId) > 0, 'request-latency-avg');
      assert.ok(sample(samples, 'records_per_request_avg', clientId) >= 1, 'records-per-request-avg');
      // Java's network metrics, of the same group, which dashboards read
      // too: bytes and requests on the wire, and open connections. The core
      // registers none of them yet.
      const network = ['outgoing_byte_total', 'incoming_byte_total', 'request_total', 'response_total', 'connection_count'];
      await knownIssue('the core registers no network metrics', () => {
        assert.deepEqual(
          network.filter((name) => !samples.has(`kafka_producer_metrics_${name}{client_id="${clientId}"}`)),
          [],
          "Java's network metrics missing from metrics()",
        );
        assert.ok(sample(samples, 'outgoing_byte_total', clientId) > 0, 'outgoing-byte-total');
        assert.ok(sample(samples, 'connection_count', clientId) >= 1, 'connection-count');
      });
    } finally {
      monitoring.close();
      await producer.close();
    }
  },
  TIMEOUT,
);

withOwnCluster(
  'with Kafka down, /health turns 503 within seconds, and record-error-total should count each failed record (a known issue); once Kafka is back, the first delivery turns it 200 again',
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('payments', 1, { bootstrap: cluster.bootstrap });
      const clientId = freshName('payments-service');
      const producer = stringProducer({
        ...cluster.configs,
        'client.id': clientId,
        'max.block.ms': 2000,
        'request.timeout.ms': 2000,
        'delivery.timeout.ms': 3000,
      });
      const monitoring = await startMonitoring(producer);
      let failed = 0;
      let delivered = 0;
      let next = 0;
      /** @param {Parameters<Callback>[0]} completion */
      const callback = (completion) => {
        monitoring.callback(completion);
        if (completion.exception === null) delivered++;
        else failed++;
      };
      const send = () =>
        producer.send({ record: new ProducerRecord({ topic, key: `payment-${next}`, value: `amount=${next++}` }), callback });
      /**
       * Sends a record every 200 ms, as the service's traffic does, until
       * /health answers `status`.
       *
       * @param {number} status
       */
      const sendUntilHealth = async (status) => {
        const deadline = Date.now() + DEADLINE_MS;
        for (;;) {
          const health = await monitoring.health();
          if (health.status === status) return health;
          assert.ok(Date.now() < deadline, `/health did not answer ${status} within ${DEADLINE_MS / 1000} s`);
          await send();
          await sleep(200);
        }
      };
      try {
        for (let i = 0; i < 5; i++) await send();
        await producer.flush();
        assert.deepEqual([delivered, failed, (await monitoring.health()).status], [5, 0, 200]);

        await cluster.stopBroker(0);
        const stopped = Date.now();
        const red = await sendUntilHealth(503);
        const tookMs = Date.now() - stopped;
        assert.match(red.body, /^TimeoutError: /);
        // max.block.ms or delivery.timeout.ms, and the sends in between.
        assert.ok(tookMs < 2000 + 3000 + 10000, `/health turned 503 ${tookMs} ms after Kafka stopped`);

        await cluster.startBroker(0);
        await sendUntilHealth(200);
        await producer.flush();
        const samples = await monitoring.scrape();
        assert.ok(failed > 0);
        assert.equal(delivered + failed, next, 'every record completed once');
        assert.ok(sample(samples, 'record_send_total', clientId) >= delivered, 'record-send-total counts the delivered records');
        // Java counts a record that failed inside send(), waiting for the
        // topic's metadata, as one that failed in its batch: both reach
        // record-error-total (the "errors" sensor). Only a batch's failures
        // reach the topic's record-error-total, so that one is not checked.
        await knownIssue('design/current/producer/DECISIONS.md, entry 31', () =>
          assert.equal(sample(samples, 'record_error_total', clientId), failed, 'record-error-total counts each failed record'),
        );
      } finally {
        monitoring.close();
        await producer.close();
      }
    }),
  TIMEOUT,
);
