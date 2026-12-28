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

// Use case: a web service answers within a deadline of its own, here 500 ms,
// even while Kafka is slow. Its handler waits for the record's delivery with
// future.get({ timeout }); when the deadline passes first, the wait rejects
// with the root package's TimeoutError, Java's
// java.util.concurrent.TimeoutException, and the service answers 202
// Accepted, not an error: the record is still on its way, and it lands.
// Giving up the wait does not give up the record, and neither does
// future.cancel(), which answers false, as for Java's record future. The
// record's callback runs once it lands, with its metadata, and a later get()
// resolves with it, which a status endpoint can answer from. A service that
// answers with an error at its deadline invites the caller's retry, and the
// topic then holds the event twice: the retry is a new record, which the
// producer's idempotence cannot tell from the first. Here the broker holds
// the service's produce requests for 2 s, as a slow broker does.

const assert = require('node:assert/strict');

const { TimeoutError } = require('@confluentinc/kafka-javascript');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  newTopic,
  readPartition,
  stringProducer,
  useCaseTests,
  withSlowRequests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').RecordMetadata} RecordMetadata */

useCaseTests('bounded wait');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the bounded-wait use-case test: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const DEADLINE_MS = 500;

it(
  'the deadline passes while the broker is slow: get({ timeout }) rejects with TimeoutError, the service answers 202, cancel() answers false, and the record lands, its callback and a later get() giving its metadata; an error answer and the caller retry write the event twice',
  async () => {
    const topic = await newTopic('signups');
    const clientId = 'deadline-service';
    const producer = stringProducer({ ...clientConfigs(), 'client.id': clientId, 'linger.ms': 0 });
    await producer.partitionsFor(topic);

    await withSlowRequests({ handler: 'handleProduceRequest', clientId, count: 2, delayMs: 2000 }, async () => {
      /** @type {RecordMetadata | null} */
      let reported = null;
      const started = Date.now();
      const future = await producer.send({
        record: new ProducerRecord({ topic, key: 'signup-1', value: 'signup-1' }),
        callback: ({ metadata, exception }) => void (reported = exception === null ? metadata : null),
      });
      await assert.rejects(future.get({ timeout: DEADLINE_MS }), (e) => {
        assert.ok(e instanceof TimeoutError, String(e));
        // The core's text; Java's says "Timeout after waiting for 500 ms."
        // (a deviation javascript/CLAUDE.md records).
        assert.equal(e.message, `Timed out waiting for KafkaFuture after ${DEADLINE_MS} ms`);
        return true;
      });
      const answeredMs = Date.now() - started;
      assert.ok(answeredMs < DEADLINE_MS + 400, `the service answered 202 after ${answeredMs} ms`);
      assert.equal(future.isDone(), false, 'the record is still on its way');
      assert.equal(future.cancel(true), false, "a record's future is never cancelled");

      const metadata = await future.get();
      assert.equal(metadata.offset, 0n, 'the record landed');
      assert.equal(reported, metadata, 'its callback reported it');

      // A service that answers with an error, and the caller's retry.
      const first = await producer.send(new ProducerRecord({ topic, key: 'signup-2', value: 'signup-2' }));
      await assert.rejects(first.get({ timeout: DEADLINE_MS }), TimeoutError);
      const retry = await producer.send(new ProducerRecord({ topic, key: 'signup-2', value: 'signup-2' }));
      await retry.get();
      await first.get();
    });
    await producer.close();
    assert.deepEqual(
      (await readPartition(topic)).map((record) => record.value),
      ['signup-1', 'signup-2', 'signup-2'],
      'signup-1 once; signup-2 twice, after the error answer and the retry',
    );
  },
  TIMEOUT,
);
