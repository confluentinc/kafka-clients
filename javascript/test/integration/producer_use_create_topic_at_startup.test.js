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

// Use case: a service makes sure its topic exists when it starts, with the
// partitions it wants, as many services do where the brokers do not create
// topics on demand; then it writes. A deploy starts three instances at once,
// and each asks for the topic: one creates it, and the others get
// TopicExistsError, with the broker's message, through the topic's future,
// and carry on; every instance's records land. A later version that asks for
// more partitions gets TopicExistsError too: creating a topic never changes
// one that exists, as in Java, so the topic keeps its partitions.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { Admin, CreateTopicsOptions, NewTopic } = require('@confluentinc/kafka-javascript/admin');
const { TopicExistsError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { topicMetadata } = require('./_fetch_records');
const { BOOTSTRAP, TIMEOUT, clientConfigs, freshName, readPartition, stringProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('create topic at startup');

const PARTITIONS = 6;

/**
 * What an instance does at startup: asks for `topic` with `partitions`
 * partitions, and answers 'created', or 'exists' when the broker says it
 * exists; any other error fails the startup.
 *
 * @param {string} topic
 * @param {number} partitions
 * @returns {Promise<{ outcome: 'created' | 'exists', error?: TopicExistsError }>}
 */
async function ensureTopic(topic, partitions) {
  const admin = Admin.create(clientConfigs());
  try {
    const result = admin.createTopics({
      newTopics: [new NewTopic({ name: topic, numPartitions: partitions, replicationFactor: 1 })],
      options: new CreateTopicsOptions({ timeoutMs: 30000 }),
    });
    const future = result.values().get(topic);
    assert.ok(future);
    try {
      await future.get();
      return { outcome: 'created' };
    } catch (e) {
      const cause = e instanceof ExecutionError ? e.cause : e;
      if (cause instanceof TopicExistsError) return { outcome: 'exists', error: cause };
      throw e;
    }
  } finally {
    await admin.close();
  }
}

/**
 * An instance's whole startup and first work: the topic, then `count`
 * records keyed by the instance.
 *
 * @param {string} topic
 * @param {string} instance
 * @param {number} count
 */
async function startInstance(topic, instance, count) {
  const startup = await ensureTopic(topic, PARTITIONS);
  const producer = stringProducer(clientConfigs());
  const futures = [];
  for (let i = 0; i < count; i++)
    futures.push(await producer.send(new ProducerRecord({ topic, key: instance, value: `${instance}-${i}` })));
  for (const future of futures) await future.get();
  await producer.close();
  return startup;
}

it(
  'three instances start at once and each asks for the topic: one creates it, the others get TopicExistsError and carry on, and all their records land; a later ask for more partitions changes nothing',
  async () => {
    const topic = freshName('orders');
    const instances = ['instance-a', 'instance-b', 'instance-c'];
    const startups = await Promise.all(instances.map((instance) => startInstance(topic, instance, 10)));
    assert.deepEqual(startups.map(({ outcome }) => outcome).sort(), ['created', 'exists', 'exists']);
    for (const { error } of startups.filter(({ outcome }) => outcome === 'exists'))
      assert.equal(error?.message, `Topic '${topic}' already exists.`);

    const { partitions } = await topicMetadata(BOOTSTRAP, topic);
    assert.equal(partitions.length, PARTITIONS);
    /** @type {Map<string, string[]>} */
    const byInstance = new Map();
    for (let partition = 0; partition < PARTITIONS; partition++)
      for (const { key, value } of await readPartition(topic, partition))
        byInstance.set(String(key), [...(byInstance.get(String(key)) ?? []), String(value)]);
    assert.deepEqual(
      [...byInstance].sort(),
      instances.map((instance) => [instance, Array.from({ length: 10 }, (_, i) => `${instance}-${i}`)]),
      "each instance's records, once, in order",
    );

    const later = await ensureTopic(topic, PARTITIONS * 2);
    assert.equal(later.outcome, 'exists');
    assert.equal((await topicMetadata(BOOTSTRAP, topic)).partitions.length, PARTITIONS, 'the topic keeps its partitions');
  },
  TIMEOUT,
);
