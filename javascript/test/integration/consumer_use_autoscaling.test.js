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

// Use case: an autoscaler runs one instance of the application when traffic
// is low and three when it is high, while records keep coming. The group
// moves partitions between the instances on its own: a new instance takes a
// share, an instance that stops gives its share back, and an instance keeps
// the partitions it is not giving up (KIP-848 moves partitions one by one;
// nobody stops the world). Each instance commits after each batch and in
// onPartitionsRevoked, so a partition's new owner goes on exactly where its
// old owner stopped: every record is handled once, in order within its
// partition. The instances here are consumers of one process, each with its
// own loop, as separate processes would be.

const assert = require('node:assert/strict');

const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('autoscaling');

/**
 * Waits until `done()` holds.
 *
 * @param {() => boolean} done
 * @param {() => string} what what it waits for, for the failure's message
 */
async function waitUntil(done, what) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what()}: not within ${DEADLINE_MS / 1000} s`);
    await sleep(100);
  }
}

it(
  'scaling from one instance to three and back while records flow: partitions move without stopping the instances that keep theirs, and every record is handled once, in order within its partition',
  async () => {
    const PARTITIONS = 6;
    const topic = await newTopic('orders', PARTITIONS);
    const group = freshName('group');
    /** @type {string[]} every record handled, as `partition:sequence`, by all instances in the order handled */
    const log = [];

    // Records keep coming: one to each partition every 100 ms.
    const written = Array.from({ length: PARTITIONS }, () => 0);
    let producing = true;
    const producer = new KafkaProducer({ configs: { ...clientConfigs(), acks: 'all' } });
    const writing = (async () => {
      try {
        const futures = [];
        while (producing) {
          for (let partition = 0; partition < PARTITIONS; partition++) {
            const value = Buffer.from(`${partition}:${written[partition]++}`);
            futures.push(await producer.send(new ProducerRecord({ topic, partition, key: null, value })));
          }
          await sleep(100);
        }
        await producer.flush();
        for (const future of futures) await future.get();
      } finally {
        await producer.close();
      }
    })();

    /** @type {{ stopping: boolean, loop: Promise<void> }[]} every instance started, stopped at the end whatever happens */
    const started = [];
    /**
     * An instance of the application: a consumer and its loop.
     *
     * @param {string} name
     */
    const start = (name) => {
      const consumer = stringConsumer(appConfigs(group));
      const instance = {
        name,
        /** @type {Set<number>} the partitions it owns */
        owned: new Set(),
        /** @type {string[]} `+N` for each partition assigned, `-N` for each revoked */
        events: /** @type {string[]} */ ([]),
        handled: 0,
        stopping: false,
        /** @type {Promise<void>} */
        loop: Promise.resolve(),
      };
      instance.loop = (async () => {
        await consumer.subscribe({
          topics: [topic],
          callback: {
            onPartitionsAssigned: ({ partitions }) => {
              for (const partition of partitions) {
                instance.owned.add(partition.partition);
                instance.events.push(`+${partition.partition}`);
              }
            },
            onPartitionsRevoked: async ({ partitions }) => {
              if (partitions.size > 0) await consumer.commitSync();
              for (const partition of partitions) {
                instance.owned.delete(partition.partition);
                instance.events.push(`-${partition.partition}`);
              }
            },
          },
        });
        while (!instance.stopping) {
          for (const record of await consumer.poll(100)) {
            log.push(String(record.value));
            instance.handled++;
          }
          await consumer.commitSync();
        }
        await consumer.close();
      })();
      started.push(instance);
      return instance;
    };
    /** @param {ReturnType<typeof start>} instance */
    const stop = async (instance) => {
      instance.stopping = true;
      await instance.loop;
    };

    try {
      const a = start('a');
      await waitUntil(
        () => a.owned.size === PARTITIONS && a.handled > 0,
        () => `a alone owns ${[...a.owned]}`,
      );

      // Traffic is high: two more instances.
      const b = start('b');
      const c = start('c');
      const instances = [a, b, c];
      await waitUntil(
        () => instances.every((each) => each.owned.size === 2),
        () => `two partitions each; ${instances.map((each) => `${each.name} owns ${[...each.owned]}`).join('; ')}`,
      );
      const peakA = [...a.owned];
      const handledAtPeak = instances.map((each) => each.handled);
      await waitUntil(
        () => instances.every((each, i) => each.handled > /** @type {number} */ (handledAtPeak[i])),
        () => `each instance handles its share; handled ${instances.map((each) => each.handled)}`,
      );

      // Traffic is low again: back to one.
      await stop(c);
      await stop(b);
      await waitUntil(
        () => a.owned.size === PARTITIONS,
        () => `a owns all again; a owns ${[...a.owned]}`,
      );
      producing = false;
      await writing;
      const total = written.reduce((sum, count) => sum + count, 0);
      await waitUntil(
        () => log.length >= total,
        () => `all ${total} records handled; ${log.length} so far`,
      );
      // What a went through while the others came and went; its own close
      // revokes the rest.
      const eventsOfA = [...a.events];
      await stop(a);

      assert.equal(new Set(log).size, log.length, 'no record handled twice');
      assert.equal(log.length, total, 'every record handled');
      for (let partition = 0; partition < PARTITIONS; partition++) {
        const sequences = log.filter((entry) => entry.startsWith(`${partition}:`)).map((entry) => Number(entry.split(':')[1]));
        assert.deepEqual(
          sequences,
          Array.from({ length: written[partition] ?? 0 }, (_, i) => i),
          `partition ${partition} in order`,
        );
        assert.equal(await committedOffset(group, tp(topic, partition)), BigInt(written[partition] ?? 0));
      }
      assert.ok(b.handled > 0 && c.handled > 0, `the new instances handled records: b ${b.handled}, c ${c.handled}`);
      for (const partition of peakA) {
        assert.ok(
          !eventsOfA.includes(`-${partition}`),
          `a kept partition ${partition} while the others came and went; a's events: ${eventsOfA.join(' ')}`,
        );
      }
    } finally {
      producing = false;
      await writing.catch(() => {});
      for (const instance of started) instance.stopping = true;
      await Promise.allSettled(started.map((instance) => instance.loop));
    }
  },
  TIMEOUT,
);
