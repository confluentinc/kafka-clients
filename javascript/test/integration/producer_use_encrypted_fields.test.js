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

// Use case: a sensitive field is encrypted before it leaves the application,
// as applications under PCI or privacy rules do with card numbers. The value
// serializer encrypts the card number (AES-256-GCM) under the current data
// key and adds a header naming the key, enc-key-id, as a Java serializer may
// add headers in serialize(topic, headers, data); the readers' deserializer
// reads that header to pick the key. The record's other fields, and its key,
// which the partitioner needs, stay readable. The data key is rotated
// midway: each record names its own key, so the records written before and
// after the rotation all decrypt. The trace id header the application set on
// each record comes first, the serializer's header after it, and the
// brokers hold no card number in clear.

const assert = require('node:assert/strict');
const crypto = require('node:crypto');

const { StringDeserializer, StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, appConfigs, clientConfigs, freshName, newTopic, pollUntil, readPartition, track, useCaseTests } = require('./_use_cases');

/** @typedef {{ id: string, card: string, amount: number }} Payment */
/** @typedef {import('@confluentinc/kafka-javascript/common/serialization').Serializer<Payment>} PaymentSerializer */
/** @typedef {import('@confluentinc/kafka-javascript/common/serialization').Deserializer<Payment>} PaymentDeserializer */

const it = useCaseTests('encrypted fields');

const PAYMENTS = 20;

/**
 * Encrypts each payment's card number under the current data key, and names
 * the key in the record's enc-key-id header.
 *
 * @implements {PaymentSerializer}
 */
class EncryptingSerializer {
  /**
   * @param {Map<string, Buffer>} keys
   * @param {() => string} currentKeyId
   */
  constructor(keys, currentKeyId) {
    this.keys = keys;
    this.currentKeyId = currentKeyId;
  }

  /** @param {Parameters<PaymentSerializer['serialize']>[0]} options */
  serialize({ headers, data }) {
    if (data === null) return null;
    const keyId = this.currentKeyId();
    const iv = crypto.randomBytes(12);
    const cipher = crypto.createCipheriv('aes-256-gcm', /** @type {Buffer} */ (this.keys.get(keyId)), iv);
    const sealed = Buffer.concat([cipher.update(data.card, 'utf8'), cipher.final()]);
    headers.add({ key: 'enc-key-id', value: Buffer.from(keyId) });
    const card = Buffer.concat([iv, cipher.getAuthTag(), sealed]).toString('base64');
    return Buffer.from(JSON.stringify({ id: data.id, amount: data.amount, card }));
  }
}

/**
 * Decrypts each payment's card number with the data key its enc-key-id
 * header names.
 *
 * @implements {PaymentDeserializer}
 */
class DecryptingDeserializer {
  /** @param {Map<string, Buffer>} keys */
  constructor(keys) {
    this.keys = keys;
  }

  /** @param {Parameters<PaymentDeserializer['deserialize']>[0]} options */
  deserialize({ headers, data }) {
    const keyId = String(headers.lastHeader('enc-key-id')?.value());
    const key = this.keys.get(keyId);
    assert.ok(key, `no data key ${keyId}`);
    const stored = JSON.parse(data.toString());
    const blob = Buffer.from(stored.card, 'base64');
    const decipher = crypto.createDecipheriv('aes-256-gcm', key, blob.subarray(0, 12));
    decipher.setAuthTag(blob.subarray(12, 28));
    const card = Buffer.concat([decipher.update(blob.subarray(28)), decipher.final()]).toString('utf8');
    return { id: stored.id, amount: stored.amount, card };
  }
}

/** @param {number} i */
function cardOf(i) {
  return `4111 1111 1111 ${String(1000 + i)}`;
}

it(
  "the serializer encrypts the card number and names its data key in a header; rotated midway, every record decrypts with its own key, after the application's own header, and no card number reaches the brokers in clear",
  async () => {
    const topic = await newTopic('payments');
    const keys = new Map([
      ['key-2026-11', crypto.randomBytes(32)],
      ['key-2026-12', crypto.randomBytes(32)],
    ]);
    let current = 'key-2026-11';
    /** @type {KafkaProducer<string, Payment>} */
    const producer = new KafkaProducer({
      configs: clientConfigs(),
      keySerializer: new StringSerializer(),
      valueSerializer: new EncryptingSerializer(keys, () => current),
    });
    try {
      for (let i = 0; i < PAYMENTS; i++) {
        if (i === PAYMENTS / 2) current = 'key-2026-12'; // the rotation
        const record = new ProducerRecord({
          topic,
          partition: null,
          key: `payment-${i}`,
          value: { id: `payment-${i}`, card: cardOf(i), amount: 10 + i },
          headers: [['trace-id', Buffer.from(`trace-${i}`)]],
        });
        await (await producer.send(record)).get();
      }
    } finally {
      await producer.close();
    }

    const stored = await readPartition(topic);
    assert.equal(stored.length, PAYMENTS);
    for (const [i, record] of stored.entries()) {
      assert.ok(!String(record.value).includes('4111'), `payment-${i}'s card number is not in clear: ${record.value}`);
      assert.equal(JSON.parse(String(record.value)).amount, 10 + i, 'the other fields stay readable');
      assert.deepEqual(record.headers, [
        ['trace-id', `trace-${i}`],
        ['enc-key-id', i < PAYMENTS / 2 ? 'key-2026-11' : 'key-2026-12'],
      ]);
    }

    /** @type {KafkaConsumer<string, Payment>} */
    const reader = track(
      new KafkaConsumer({
        configs: appConfigs(freshName('payments-reader')),
        keyDeserializer: new StringDeserializer(),
        valueDeserializer: new DecryptingDeserializer(keys),
      }),
    );
    await reader.subscribe([topic]);
    /** @type {Payment[]} */
    const read = [];
    await pollUntil(
      reader,
      () => read.length === PAYMENTS,
      (record) => void read.push(/** @type {Payment} */ (record.value)),
      'every payment',
    );
    await reader.close();
    assert.deepEqual(
      read,
      Array.from({ length: PAYMENTS }, (_, i) => ({ id: `payment-${i}`, amount: 10 + i, card: cardOf(i) })),
    );
  },
  TIMEOUT,
);
