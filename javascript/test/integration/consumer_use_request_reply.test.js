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

// Use case: request and reply over Kafka. A requester writes a request with a
// correlation id and the topic to answer on in its headers, and waits for the
// reply with that id, up to a timeout. A responding service, a consumer group,
// answers each request on that topic with the same id. The requester reads
// the reply topic without a group, from its end: seekToEnd() is lazy, so it
// asks for its position before the first request, or a quick reply could land
// before the end is looked up, and be skipped. Both sides fetch with a short
// fetch.max.wait.ms, for a quick round trip. Replies to other requesters, and
// late replies to requests that timed out, match no waiting request and are
// dropped.

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, appConfigs, clientConfigs, freshName, newTopic, sleep, stringConsumer, tp, useCaseTests } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */

const it = useCaseTests('request and reply');

/** Fetches answered as soon as there is a record, for a quick round trip. */
const QUICK = { 'fetch.max.wait.ms': 10 };

/**
 * @param {StringRecord} record
 * @param {string} key
 */
function header(record, key) {
  return record.headers.lastHeader(key)?.value()?.toString() ?? '';
}

function stringProducer() {
  return new KafkaProducer({
    configs: { ...clientConfigs(), acks: 'all', 'linger.ms': 0 },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
}

/**
 * The responding service: it answers each request of `requests` after
 * `delayFor(value)` ms, and commits after each batch.
 *
 * @param {string} requests
 * @param {(value: string) => number} [delayFor]
 */
async function startResponder(requests, delayFor = () => 0) {
  const consumer = stringConsumer(appConfigs(freshName('responder'), QUICK));
  const producer = stringProducer();
  await consumer.subscribe([requests]);
  let running = true;
  const loop = (async () => {
    while (running) {
      const records = await consumer.poll(50);
      for (const record of records) {
        const value = String(record.value);
        const delay = delayFor(value);
        if (delay > 0) await sleep(delay);
        const future = await producer.send(
          new ProducerRecord({
            topic: header(record, 'reply-to'),
            partition: null,
            key: record.key,
            value: `reply to ${value}`,
            headers: [['correlation-id', Buffer.from(header(record, 'correlation-id'))]],
          }),
        );
        await future.get();
      }
      if (!records.isEmpty()) await consumer.commitSync();
    }
  })();
  return {
    async stop() {
      running = false;
      await loop;
      await consumer.close();
      await producer.close();
    },
  };
}

/** The requesting side: a producer, and a reply consumer without a group. */
class Requester {
  /** @type {Map<string, { resolve: (reply: string) => void, timer: NodeJS.Timeout }>} */
  waiting = new Map();
  /** @type {string[]} replies no request waited for */
  dropped = [];
  running = true;
  producer = stringProducer();
  /** @type {Promise<void>} */
  loop = Promise.resolve();

  /**
   * @param {string} requests
   * @param {string} replies
   */
  constructor(requests, replies) {
    this.requests = requests;
    this.replies = replies;
    this.consumer = stringConsumer({ ...clientConfigs(), 'group.protocol': 'consumer', ...QUICK });
  }

  async start() {
    await this.consumer.assign([tp(this.replies)]);
    await this.consumer.seekToEnd([tp(this.replies)]);
    // Fixes the start now: seekToEnd() alone looks the end up at the next poll.
    await this.consumer.position(tp(this.replies));
    this.loop = (async () => {
      while (this.running) {
        for (const record of await this.consumer.poll(20)) {
          const id = header(record, 'correlation-id');
          const waiter = this.waiting.get(id);
          if (waiter === undefined) {
            this.dropped.push(String(record.value));
            continue;
          }
          this.waiting.delete(id);
          clearTimeout(waiter.timer);
          waiter.resolve(String(record.value));
        }
      }
    })();
  }

  /**
   * Sends `value` and returns its reply, or fails after `timeoutMs`.
   *
   * @param {string} value
   * @param {number} timeoutMs
   * @returns {Promise<string>}
   */
  async request(value, timeoutMs) {
    const id = randomUUID();
    /** @type {Promise<string>} */
    const reply = new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.waiting.delete(id);
        reject(new Error(`no reply to ${value} within ${timeoutMs} ms`));
      }, timeoutMs);
      this.waiting.set(id, { resolve, timer });
    });
    const future = await this.producer.send(
      new ProducerRecord({
        topic: this.requests,
        partition: null,
        key: null,
        value,
        headers: [
          ['correlation-id', Buffer.from(id)],
          ['reply-to', Buffer.from(this.replies)],
        ],
      }),
    );
    await future.get();
    return reply;
  }

  async stop() {
    this.running = false;
    await this.loop;
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'two requesters share a reply topic: each of their concurrent requests gets its own reply, quickly, and the replies meant for the other are dropped',
  async () => {
    const requests = await newTopic('requests', 2);
    const replies = await newTopic('replies');
    const responder = await startResponder(requests);
    const x = new Requester(requests, replies);
    const y = new Requester(requests, replies);
    try {
      await x.start();
      await y.start();
      /** @type {number[]} */
      const roundTrips = [];
      /**
       * @param {Requester} requester
       * @param {string} value
       */
      const timed = async (requester, value) => {
        const start = Date.now();
        const reply = await requester.request(value, 30_000);
        roundTrips.push(Date.now() - start);
        return reply;
      };
      const names = Array.from({ length: 10 }, (_, i) => `order-${i}`);
      const [fromX, fromY] = await Promise.all([
        Promise.all(names.map((name) => timed(x, `x:${name}`))),
        Promise.all(names.map((name) => timed(y, `y:${name}`))),
      ]);

      assert.deepEqual(
        fromX,
        names.map((name) => `reply to x:${name}`),
      );
      assert.deepEqual(
        fromY,
        names.map((name) => `reply to y:${name}`),
      );
      // Each sees the other's ten replies, which match none of its requests.
      const until = Date.now() + 10_000;
      while ((x.dropped.length < 10 || y.dropped.length < 10) && Date.now() < until) await sleep(20);
      assert.deepEqual(x.dropped.sort(), names.map((name) => `reply to y:${name}`).sort());
      assert.deepEqual(y.dropped.sort(), names.map((name) => `reply to x:${name}`).sort());
      roundTrips.sort((a, b) => a - b);
      const median = roundTrips[Math.floor(roundTrips.length / 2)] ?? Infinity;
      assert.ok(median < 1000, `median round trip ${median} ms (all: ${roundTrips})`);
    } finally {
      await x.stop();
      await y.stop();
      await responder.stop();
    }
  },
  TIMEOUT,
);

it(
  'a request the service answers too late fails at its timeout; its late reply is dropped, and the next request gets its own reply',
  async () => {
    const requests = await newTopic('requests');
    const replies = await newTopic('replies');
    const responder = await startResponder(requests, (value) => (value.startsWith('slow') ? 1500 : 0));
    const requester = new Requester(requests, replies);
    try {
      await requester.start();
      await assert.rejects(requester.request('slow-1', 500), { message: 'no reply to slow-1 within 500 ms' });
      assert.equal(await requester.request('fast-1', 30_000), 'reply to fast-1');
      assert.deepEqual(requester.dropped, ['reply to slow-1'], 'the late reply matched no request');
    } finally {
      await requester.stop();
      await responder.stop();
    }
  },
  TIMEOUT,
);
