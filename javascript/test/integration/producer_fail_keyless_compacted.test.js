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

// Failure: a service keeps each user's latest profile in a compacted topic
// (cleanup.policy=compact), keyed by user id, and one code path sends an
// update without a key: copied from a topic that needs none, or with the key
// null for a user that has no id yet. The broker refuses a record without a
// key on a compacted topic, and with it the batch that holds it: the keyless
// update fails with InvalidRecordError and the broker's message, "Compacted
// topic cannot accept message without key in topic partition ...", and the
// good updates of its batch fail with Java's KafkaError for being in it, as in
// producer_fail_wrong_clock: Java's Sender reports a batch's record errors
// the same way. A key read from a missing field, undefined, is refused at
// once with TypeError, before anything is sent. The fix is a key on every
// record; a tombstone, the key with a null value, is what deletes a user.

const assert = require('node:assert/strict');

const { InvalidRecordError, KafkaError } = require('@confluentinc/kafka-javascript/common');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, clientConfigs, newTopic, readPartition, stringProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('keyless record to a compacted topic');

const IN_ITS_BATCH = 'Failed to append record because it was part of a batch which had one more more invalid records';
const USERS = 10;
const KEYLESS = 3;

/**
 * The profile service: a compacted topic, and a function that sends one
 * update a user, in one batch, the key of each `keyOf` gives, and returns each
 * update's failure, or null.
 */
async function profiles() {
  const topic = await newTopic('profiles', 1, { configs: { 'cleanup.policy': 'compact' } });
  const producer = stringProducer({ ...clientConfigs(), 'linger.ms': 100 });
  await producer.partitionsFor(topic);
  /**
   * @param {(i: number) => string | null} keyOf
   * @param {(i: number) => string | null} [valueOf]
   */
  const update = async (keyOf, valueOf = (i) => `{"name":"user ${i}"}`) => {
    /** @type {(Error | null)[]} */
    const failures = [];
    await Promise.all(
      Array.from({ length: USERS }, (_, i) =>
        producer.send({
          record: new ProducerRecord({ topic, key: keyOf(i), value: valueOf(i) }),
          callback: ({ exception }) => void (failures[i] = exception),
        }),
      ),
    );
    await producer.flush();
    return failures;
  };
  return { topic, update };
}

it(
  "an update without a key: it fails with InvalidRecordError and the broker's message, and the good updates of its batch fail with KafkaError for being in it, as Java's do; the broker stores nothing of the batch",
  async () => {
    const { topic, update } = await profiles();
    const failures = await update((i) => (i === KEYLESS ? null : `user-${i}`));

    failures.forEach((failure, i) => {
      if (i === KEYLESS) {
        assert.ok(failure instanceof InvalidRecordError, String(failure));
        assert.equal(failure.message, `Compacted topic cannot accept message without key in topic partition ${topic}-0`);
      } else {
        assert.ok(failure instanceof KafkaError, `user-${i}: ${String(failure)}`);
        assert.equal(failure.constructor, KafkaError, `user-${i}: a KafkaError itself`);
        assert.equal(failure.message, IN_ITS_BATCH);
      }
    });
    assert.deepEqual(await readPartition(topic), [], 'the broker stored nothing of the batch');
  },
  TIMEOUT,
);

it(
  'a key read from a missing field, undefined, is refused at once with TypeError, before anything is sent',
  () => {
    /** @type {{ id?: string, name: string }} */
    const user = { name: 'no id yet' };
    assert.throws(
      () => new ProducerRecord({ topic: 'profiles', key: /** @type {string} */ (user.id), value: user.name }),
      (/** @type {Error} */ e) => {
        assert.ok(e instanceof TypeError, String(e));
        assert.equal(e.message, "key must not be undefined. Leave the key out, or pass null for Java's null");
        return true;
      },
    );
  },
  TIMEOUT,
);

it(
  'the fix: a key on every update; every update lands, and a tombstone, the key with a null value, deletes a user',
  async () => {
    const { topic, update } = await profiles();
    assert.deepEqual(await update((i) => `user-${i}`), Array(USERS).fill(null));
    assert.deepEqual(
      await update(
        (i) => `user-${i}`,
        (i) => (i === KEYLESS ? null : `{"name":"user ${i}","plan":"pro"}`),
      ),
      Array(USERS).fill(null),
    );

    const stored = await readPartition(topic);
    assert.equal(stored.length, 2 * USERS);
    assert.deepEqual(stored[USERS + KEYLESS], { offset: USERS + KEYLESS, key: `user-${KEYLESS}`, value: null, headers: [] });
  },
  TIMEOUT,
);
