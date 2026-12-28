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

// Use case: the application decides where records go. A multi-tenant service
// gives each tenant a partition of its own, named in the ProducerRecord: each
// record lands in its tenant's partition, in order, and the delivery report
// names it. A partition number the topic does not have, such as one
// hard-coded for a bigger topic in another environment, fails the record
// after max.block.ms with Java's TimeoutError, through its future and its
// callback. Records with no key and no partition, such as log lines, are
// spread over every partition as Java 4.4's built-in partitioner spreads
// them: the producer sticks to one partition until it has written batch.size
// bytes there, then picks another, so over time each partition gets a share,
// in send order within it.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, clientConfigs, newTopic, readPartition, stringProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('choose partition');

const PARTITIONS = 4;
const MAX_BLOCK_MS = 2000;

it(
  "each tenant's records land in the partition the application names, in order, and the delivery report names it; a partition the topic does not have fails its record after max.block.ms with Java's TimeoutError",
  async () => {
    const topic = await newTopic('tenant-events', PARTITIONS);
    const producer = stringProducer({ ...clientConfigs(), 'max.block.ms': MAX_BLOCK_MS });
    const tenants = ['acme', 'globex', 'initech', 'umbrella'];
    const futures = [];
    for (let i = 0; i < 40; i++) {
      const tenant = i % tenants.length;
      futures.push({
        tenant,
        future: await producer.send(new ProducerRecord({ topic, partition: tenant, key: null, value: `${tenants[tenant]}-${i}` })),
      });
    }
    for (const { tenant, future } of futures) assert.equal((await future.get()).partition, tenant);
    for (let partition = 0; partition < PARTITIONS; partition++)
      assert.deepEqual(
        (await readPartition(topic, partition)).map(({ value }) => value),
        Array.from({ length: 10 }, (_, i) => `${tenants[partition]}-${i * tenants.length + partition}`),
        `${tenants[partition]}'s partition`,
      );

    /** @type {(Error | null)[]} */
    const calls = [];
    const wrong = await producer.send({
      record: new ProducerRecord({ topic, partition: 9, key: null, value: 'tenant-9-event' }),
      callback: ({ exception }) => void calls.push(exception),
    });
    /** @type {unknown} */
    let failure;
    await assert.rejects(wrong.get(), (e) => {
      assert.ok(e instanceof ExecutionError, String(e));
      failure = e.cause;
      return true;
    });
    assert.ok(failure instanceof TimeoutError, String(failure));
    assert.equal(
      failure.message,
      `Partition 9 of topic ${topic} with partition count ${PARTITIONS} is not present in metadata after ${MAX_BLOCK_MS} ms.`,
    );
    assert.deepEqual(calls, [failure]);
    await producer.close();
  },
  TIMEOUT,
);

it(
  'records with no key and no partition spread over every partition, sticking to one for batch.size bytes at a time, as Java 4.4 does; each lands once, in send order within its partition',
  async () => {
    const topic = await newTopic('log-lines', PARTITIONS);
    const producer = stringProducer({ ...clientConfigs(), 'batch.size': 4096, 'linger.ms': 5 });
    const lines = Array.from({ length: 2000 }, (_, i) => `line-${String(i).padStart(4, '0')} ${'.'.repeat(90)}`);
    const futures = [];
    for (const line of lines) futures.push(await producer.send(new ProducerRecord({ topic, partition: null, key: null, value: line })));
    await producer.flush();
    for (const future of futures) await future.get();
    await producer.close();

    const stored = [];
    for (let partition = 0; partition < PARTITIONS; partition++)
      stored.push((await readPartition(topic, partition)).map(({ value }) => String(value)));
    const shares = stored.map((values) => values.length);
    console.log(`2000 keyless lines over ${PARTITIONS} partitions: ${shares.join(', ')}`);
    for (const share of shares)
      assert.ok(share >= lines.length / PARTITIONS / 4, `a partition got ${share} of ${lines.length}: ${shares.join(', ')}`);
    for (const values of stored) assert.deepEqual(values, [...values].sort(), 'send order within the partition');
    assert.deepEqual(stored.flat().sort(), lines, 'each line once');
  },
  TIMEOUT,
);
