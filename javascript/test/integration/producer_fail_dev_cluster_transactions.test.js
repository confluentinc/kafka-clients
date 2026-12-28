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

// Failure: a developer tries transactions on a one-broker development
// cluster that keeps Kafka's defaults for the transaction log
// (transaction.state.log.replication.factor=3, min.isr=2). The broker cannot
// create the log with three replicas, so it never has a transaction
// coordinator, and initTransactions() rejects after max.block.ms with
// TimeoutError, Java's text: "Timeout expired after 5000ms while awaiting
// InitProducerId. InitTransactions timed out - did not complete coordinator
// discovery or receive the InitProducerId response within max.block.ms."; a
// retry fails the same way. Nothing in the error names the setting. The
// same cluster takes records from a producer without transactions, idempotent
// by default, which needs no transaction log, so the cluster looks healthy.
// The fix is on the broker: transaction.state.log.replication.factor=1 and
// transaction.state.log.min.isr=1, as the test server sets, and then
// initTransactions() returns at once. A probe of Java's producer, 4.4, gave
// the same error and text.

const assert = require('node:assert/strict');

const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  freshName,
  newTopic,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

useCaseTests('dev cluster transactions');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the dev-cluster transactions use-case test: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const MAX_BLOCK_MS = 5000;
const INIT_TIMED_OUT =
  `Timeout expired after ${MAX_BLOCK_MS}ms while awaiting InitProducerId. InitTransactions timed out - ` +
  'did not complete coordinator discovery or receive the InitProducerId response within max.block.ms.';

it(
  "on a one-broker cluster with Kafka's default transaction log settings, initTransactions() rejects after max.block.ms with TimeoutError, again on retry, while a producer without transactions writes; with the log's replication at 1 it returns at once",
  async () => {
    await withCluster(
      { serverProperties: { 'transaction.state.log.replication.factor': '3', 'transaction.state.log.min.isr': '2' } },
      async (cluster) => {
        const topic = await newTopic('dev-orders', 1, { bootstrap: cluster.bootstrap });
        const producer = stringProducer({ ...cluster.configs, 'transactional.id': freshName('dev-app'), 'max.block.ms': MAX_BLOCK_MS });
        for (const attempt of ['first', 'retry']) {
          const start = Date.now();
          await assert.rejects(producer.initTransactions(), (e) => {
            assert.ok(e instanceof TimeoutError, `${attempt}: ${e}`);
            assert.equal(e.message, INIT_TIMED_OUT);
            return true;
          });
          const took = Date.now() - start;
          assert.ok(took >= MAX_BLOCK_MS - 100 && took < MAX_BLOCK_MS + 3000, `${attempt}: rejected after ${took} ms`);
        }
        await producer.close();

        const plain = stringProducer(cluster.configs);
        const metadata = await (await plain.send(new ProducerRecord({ topic, key: 'order-1', value: 'created' }))).get();
        assert.equal(metadata.offset, 0n, 'a producer without transactions writes');
        await plain.close();
      },
    );

    // The test server's own cluster sets the transaction log's replication to 1.
    const fixed = stringProducer({ ...clientConfigs(), 'transactional.id': freshName('dev-app'), 'max.block.ms': MAX_BLOCK_MS });
    const start = Date.now();
    await fixed.initTransactions();
    assert.ok(Date.now() - start < MAX_BLOCK_MS / 2, `initTransactions() took ${Date.now() - start} ms`);
    await fixed.close();
  },
  TIMEOUT,
);
