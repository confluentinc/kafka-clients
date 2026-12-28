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

// Failure: an account service sends each account's balance updates keyed by
// the account, and a reader applies them in order, so the order of one key's
// updates matters. A burst of updates goes out in several requests at once
// (max.in.flight.requests.per.connection, 5), and the first request fails
// with NOT_LEADER_OR_FOLLOWER, as when the partition's leader moves, after
// the broker held it for half a second: the requests behind it went out
// meanwhile. With idempotence off, the producer resends the failed batch
// after the later batches were stored, so the updates are stored out of
// order, and every callback reports success: nothing tells the application.
// With idempotence on, the default, the broker refuses the batches behind the
// failed one, the producer resends them after it, and the order holds. One
// corner, which Java's producer has too: when the failed request is the
// producer's very first, the broker stores the later batches as the first it
// has seen of this producer, so the failed batch can no longer go before them
// and expires after delivery.timeout.ms. An outcome probe ran each case on
// Java's producer, 4.4, with the same results.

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
  readPartition,
  stringProducer,
  useCaseTests,
  withFailingRequests,
} = require('./_use_cases');

useCaseTests('order without idempotence');
if (SKIP_CLUSTER && !SKIP)
  console.log(`skipping the order-without-idempotence use-case tests that make the broker fail requests: ${SKIP_CLUSTER}`);
const withInjector = SKIP_CLUSTER ? test.skip : test;

const UPDATES = 200;
const PAD = 'x'.repeat(80);

/**
 * Sends a burst of `UPDATES` balance updates of one account, not awaiting
 * each, while the broker holds the producer's first produce request for half
 * a second and then fails it with NOT_LEADER_OR_FOLLOWER, and flushes. With
 * `warmUp`, one update is sent and awaited first, so the broker already knows
 * the producer. Returns each update's callback outcome and what the topic
 * holds: each update's number, in the stored order.
 *
 * @param {Record<string, string | number | boolean>} configs
 * @param {{ warmUp: boolean }} options
 */
async function burstWithAFailedRequest(configs, { warmUp }) {
  const topic = await newTopic('balances');
  const clientId = freshName('account-service');
  const producer = stringProducer({ ...clientConfigs(), 'client.id': clientId, 'batch.size': 1024, 'linger.ms': 0, ...configs });
  /** @param {number} i */
  const update = (i) => new ProducerRecord({ topic, key: 'account-7', value: `update-${i}-${PAD}` });
  if (warmUp) await (await producer.send(update(-1))).get();
  else await producer.partitionsFor(topic);
  /** @type {(Error | null)[]} */
  const outcomes = [];
  await withFailingRequests(
    { handler: 'handleProduceRequest', clientId, count: 1, error: 'NOT_LEADER_OR_FOLLOWER', delayMs: 500 },
    async () => {
      await Promise.all(
        Array.from({ length: UPDATES }, (_, i) =>
          producer.send({ record: update(i), callback: ({ exception }) => void (outcomes[i] = exception) }),
        ),
      );
      await producer.flush();
    },
  );
  const stored = (await readPartition(topic)).map(({ value }) => Number(/^update-(-?\d+)-/.exec(value ?? '')?.[1])).filter((i) => i >= 0);
  return { topic, outcomes, stored };
}

const inOrder = Array.from({ length: UPDATES }, (_, i) => i);

withInjector(
  "idempotence off, five requests in flight: the failed batch is resent after later batches were stored, so the account's updates are stored out of order, while every callback reports success, as Java's do",
  async () => {
    const { outcomes, stored } = await burstWithAFailedRequest({ 'enable.idempotence': false }, { warmUp: true });

    assert.equal(outcomes.filter((outcome) => outcome === null).length, UPDATES, 'every callback reported success');
    assert.deepEqual(
      [...stored].sort((a, b) => a - b),
      inOrder,
      'every update is stored, once',
    );
    assert.notDeepEqual(stored, inOrder, 'the updates are not stored in the order they were sent');
    const first = stored.indexOf(0);
    assert.ok(
      first > 0 && stored.slice(0, first).every((i) => i > 0),
      `update 0 is stored after ${first} later updates: ${stored.slice(0, first + 3).join(', ')}, ...`,
    );
  },
  TIMEOUT,
);

withInjector(
  "idempotence on, the default: the batches behind the failed one are refused and resent after it, so the updates are stored in order and none is lost, as Java's are",
  async () => {
    const { outcomes, stored } = await burstWithAFailedRequest({}, { warmUp: true });

    assert.deepEqual(
      outcomes.filter((outcome) => outcome !== null),
      [],
    );
    assert.deepEqual(stored, inOrder);
  },
  TIMEOUT,
);

withInjector(
  "idempotence on, the failed request the producer's very first: the broker stored the later batches as the first it saw of this producer, so the failed batch expires after delivery.timeout.ms with Java's TimeoutError, and the rest are stored in order, as Java's are",
  async () => {
    const started = Date.now();
    const { topic, outcomes, stored } = await burstWithAFailedRequest(
      { 'request.timeout.ms': 5000, 'delivery.timeout.ms': 10000 },
      { warmUp: false },
    );
    const elapsed = Date.now() - started;

    const failed = outcomes.flatMap((outcome, i) => (outcome === null ? [] : [i]));
    assert.ok(failed.length > 0 && failed.length < UPDATES / 2, `${failed.length} updates failed`);
    assert.deepEqual(
      failed,
      Array.from({ length: failed.length }, (_, i) => i),
      'the failed updates are the first batch',
    );
    for (const i of failed) {
      const failure = outcomes[i];
      assert.ok(failure instanceof TimeoutError, String(failure));
      assert.equal(
        failure.message,
        `Expiring ${failed.length} record(s) for ${topic}-0:${/:(\d+) ms/.exec(failure.message)?.[1]} ms has passed since batch creation. The request has not been sent, or no server response has been received yet.`,
      );
    }
    assert.ok(elapsed >= 10000, `the batch expired after delivery.timeout.ms: ${elapsed} ms`);
    assert.deepEqual(stored, inOrder.slice(failed.length), 'the rest are stored, in order');
  },
  TIMEOUT,
);
