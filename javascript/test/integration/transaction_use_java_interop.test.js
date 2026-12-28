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

// Use case: transactions between this client and Java applications, which
// share topics in most systems. Java's console consumer reads what this
// client's transactions wrote: at read_committed only the committed ones;
// at Java's default, read_uncommitted, the aborted ones too, which is why a
// Java reader of transactional output must set isolation.level itself (this
// client's default is read_committed). The other way, Java's exactly-once
// TransactionalMessageCopier copies a topic in small transactions, aborting
// a third of them at random and copying their records again; this client,
// at read_committed, reads each record of the copy once, in order.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { withTestServer } = require('../_test_server');
const {
  BOOTSTRAP,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  newTopic,
  produce,
  readTopic,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

useCaseTests('Java transactions interop');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the Java transactions interop use-case tests, which run Java's tools: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

it(
  "Java's console consumer reads this client's transactions: with --isolation-level read_committed the committed records only, with its default the aborted ones too",
  () =>
    withTestServer(async (server) => {
      const topic = await newTopic('ledger');
      const producer = transactionalProducer();
      try {
        await producer.initTransactions();
        for (const [name, commit] of /** @type {const} */ ([
          ['kept-a', true],
          ['dropped', false],
          ['kept-b', true],
        ])) {
          await producer.beginTransaction();
          for (const { value } of values(name, 3))
            await producer.send(new ProducerRecord({ topic, partition: 0, key: null, value: String(value) }));
          if (commit) await producer.commitTransaction();
          else {
            await producer.flush();
            await producer.abortTransaction();
          }
        }
      } finally {
        await producer.close();
      }

      /** @param {string[]} extra */
      const consoleConsumer = async (extra) => {
        const result = await server.runTool('org.apache.kafka.tools.consumer.ConsoleConsumer', [
          '--bootstrap-server',
          BOOTSTRAP,
          '--topic',
          topic,
          '--from-beginning',
          '--max-messages',
          '9',
          '--timeout-ms',
          '5000',
          ...extra,
        ]);
        assert.equal(result.exit_code, 0, `ConsoleConsumer: ${result.stderr.toString()}`);
        return result.stdout.toString('utf8').split('\n').filter(Boolean);
      };
      assert.deepEqual(
        await consoleConsumer(['--isolation-level', 'read_committed']),
        [...values('kept-a', 3), ...values('kept-b', 3)].map((record) => record.value),
      );
      assert.deepEqual(
        await consoleConsumer([]),
        [...values('kept-a', 3), ...values('dropped', 3), ...values('kept-b', 3)].map((record) => record.value),
      );
    }),
  TIMEOUT,
);

it(
  "Java's TransactionalMessageCopier copies a topic two records a transaction, aborting a third of the transactions at random and copying again: this client at read_committed reads each record once, in order",
  () =>
    withTestServer(async (server) => {
      const input = await newTopic('in');
      const output = await newTopic('out');
      // Written without transactions: the copier counts what is left by
      // offsets, which markers would throw off.
      await produce(input, values('order', 100));
      const result = await server.runTool('org.apache.kafka.tools.TransactionalMessageCopier', [
        ...['--broker-list', BOOTSTRAP, '--input-topic', input, '--input-partition', '0', '--output-topic', output],
        ...[
          '--max-messages',
          '100',
          '--transaction-size',
          '2',
          '--consumer-group',
          freshName('copier'),
          '--transactional-id',
          freshName('copier'),
        ],
        ...['--enable-random-aborts', '--use-group-metadata'],
      ]);
      assert.equal(result.exit_code, 0, `TransactionalMessageCopier: ${result.stderr.toString()}`);

      assert.deepEqual(
        (await readTopic(output, 'read_committed', 100)).map((record) => record.value),
        values('order', 100).map((record) => record.value),
      );
      // An abort drops the records still waiting in Java's producer, so how
      // many aborted copies reached the log varies, from none to a few.
      const log = await readTopic(output, 'read_uncommitted', 100);
      console.log(`the copier's output holds ${log.length - 100} records of aborted transactions`);
    }),
  TIMEOUT,
);
