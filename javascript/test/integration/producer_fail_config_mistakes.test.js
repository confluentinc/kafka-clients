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

// Use case gone wrong: mistakes in a producer's configuration. Two of them
// pass without an error, as in Java. acks=1 or retries=0, set for speed with
// enable.idempotence left unset, quietly turn idempotence off, so a retry
// can store a record twice (producer_fail_duplicates_without_idempotence).
// A key the client does not know, misspelt or librdkafka's name from 1.x
// (MIGRATION.md, "Configuration"), is ignored, and the setting it meant
// keeps its default. Java logs both at INFO; here the app is told only with
// RUST_LOG=info, where the core logs Java's lines (README). The other
// mistakes fail at the constructor, with Java's message: some of them only
// with enable.idempotence=true set, and a transactional.id with acks=1 is
// refused in idempotence's terms.

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const path = require('node:path');

const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { ConfigError } = require('@confluentinc/kafka-javascript/common/config');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { fetchBatches } = require('./_fetch_records');
const { BOOTSTRAP, TIMEOUT, clientConfigs, newTopic, stringProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('producer config mistakes');

/**
 * Sends three records through a producer of `configs` to a topic of its own,
 * and returns the batches Kafka holds.
 *
 * @param {Record<string, string | number | boolean>} configs
 */
async function batchesOf(configs) {
  const topic = await newTopic('orders');
  const producer = stringProducer({ ...clientConfigs(), ...configs });
  for (let i = 0; i < 3; i++) await producer.send({ record: new ProducerRecord({ topic, key: `order-${i}`, value: 'x'.repeat(200) }) });
  await producer.flush();
  await producer.close();
  return (await fetchBatches(BOOTSTRAP, topic, 0)).batches;
}

it(
  "acks=1 or retries=0 set for speed, enable.idempotence left unset: the producer sends with no error, and with idempotence quietly off, as in Java: its batches carry no producer id, where the default producer's carry one",
  async () => {
    const byDefault = await batchesOf({});
    assert.ok(byDefault.length > 0 && byDefault.every(({ producerId }) => producerId >= 0n), 'the default producer is idempotent');
    for (const configs of /** @type {Record<string, number>[]} */ ([{ acks: 1 }, { retries: 0 }])) {
      const batches = await batchesOf(configs);
      assert.ok(batches.length > 0, JSON.stringify(configs));
      assert.deepEqual(
        batches.map(({ producerId }) => producerId),
        batches.map(() => -1n),
        `${JSON.stringify(configs)}: no producer id`,
      );
    }
  },
  TIMEOUT,
);

it(
  "1.x's compression.codec and a misspelt compresion.type are ignored, as Java ignores a key it does not know: the batches go uncompressed, where compression.type compresses them",
  async () => {
    const codecs = async (/** @type {Record<string, string>} */ configs) => [
      ...new Set((await batchesOf(configs)).map(({ codec }) => codec)),
    ];
    assert.deepEqual(await codecs({ 'compression.codec': 'gzip' }), ['none']);
    assert.deepEqual(await codecs({ 'compresion.type': 'gzip' }), ['none']);
    assert.deepEqual(await codecs({ 'compression.type': 'gzip' }), ['gzip']);
  },
  TIMEOUT,
);

it(
  "neither is reported unless RUST_LOG is set: with RUST_LOG=info the core logs Java's lines for both, at the constructor",
  () => {
    const script = `
      const { KafkaProducer } = require('@confluentinc/kafka-javascript/producer');
      const configs = { 'bootstrap.servers': '127.0.0.1:1', acks: 1, 'compression.codec': 'gzip', 'compresion.type': 'gzip' };
      new KafkaProducer({ configs }).close({ timeout: 0 });
    `;
    /** @param {Record<string, string>} env */
    const run = (env) => {
      const r = spawnSync(process.execPath, ['-e', script], {
        cwd: path.join(__dirname, '..', '..'),
        encoding: 'utf8',
        timeout: 30000,
        env: { ...process.env, RUST_LOG: '', ...env },
      });
      assert.equal(r.status, 0, r.stderr);
      return r.stderr;
    };
    const quiet = run({});
    assert.doesNotMatch(quiet, /Idempotence|not used/);
    const told = run({ RUST_LOG: 'info' });
    assert.match(told, /Idempotence will be disabled because acks is set to 1, not set to 'all'\./);
    assert.match(
      told,
      /These configurations '\[(compresion\.type, compression\.codec|compression\.codec, compresion\.type)\]' were supplied but are not used yet\./,
    );
  },
  TIMEOUT,
);

it(
  "the constructor refuses the rest with Java's message: a value of the wrong type or not a choice, the idempotence conflicts with enable.idempotence=true, librdkafka's in-flight default, a transactional.id with acks=1, a delivery.timeout.ms below linger.ms + request.timeout.ms, 1.x's metadata.broker.list, and a broker name that does not resolve",
  () => {
    const broker = { 'bootstrap.servers': BOOTSTRAP };
    /** @type {[string, Record<string, string | number | boolean>, string][]} */
    const refused = [
      [
        'linger.ms with a unit',
        { ...broker, 'linger.ms': '5ms' },
        'Invalid value 5ms for configuration linger.ms: Not a number of type LONG',
      ],
      ['acks spelt out', { ...broker, acks: 'one' }, 'Invalid value one for configuration acks: String must be one of: all, -1, 0, 1'],
      [
        'a codec short name',
        { ...broker, 'compression.type': 'gz' },
        'Invalid value gz for configuration compression.type: String must be one of: none, gzip, snappy, lz4, zstd',
      ],
      [
        'acks=1, idempotence set',
        { ...broker, acks: 1, 'enable.idempotence': true },
        'Must set acks to all in order to use the idempotent producer. Otherwise we cannot guarantee idempotence.',
      ],
      [
        'retries=0, idempotence set',
        { ...broker, retries: 0, 'enable.idempotence': true },
        'Must set retries to non-zero when using the idempotent producer.',
      ],
      [
        "librdkafka's in-flight default",
        { ...broker, 'max.in.flight.requests.per.connection': 1000000 },
        'To use the idempotent producer, max.in.flight.requests.per.connection must be set to at most 5. Current value is 1000000.',
      ],
      [
        'a transactional.id with acks=1',
        { ...broker, 'transactional.id': 'orders', acks: 1 },
        'Cannot set a transactional.id without also enabling idempotence.',
      ],
      [
        "1.x's broker list",
        { 'metadata.broker.list': BOOTSTRAP },
        'Missing required configuration "bootstrap.servers" which has no default value.',
      ],
    ];
    for (const [what, configs, message] of refused) {
      assert.throws(
        () => new KafkaProducer({ configs }),
        (/** @type {Error} */ e) => {
          assert.ok(e instanceof ConfigError, `${what}: ${e}`);
          assert.equal(e.message, message, what);
          return true;
        },
      );
    }
    // Inside Java's constructor: "Failed to construct kafka producer", the
    // ConfigError its cause.
    /** @type {[string, Record<string, string | number | boolean>, string][]} */
    const failed = [
      [
        'a delivery timeout below the others',
        { ...broker, 'delivery.timeout.ms': 30000, 'linger.ms': 1000, 'request.timeout.ms': 30000 },
        'delivery.timeout.ms should be equal to or larger than linger.ms + request.timeout.ms',
      ],
      [
        'a host name that does not resolve',
        { 'bootstrap.servers': 'kafka-prod.invalid:9092' },
        'No resolvable bootstrap urls given in bootstrap.servers',
      ],
    ];
    for (const [what, configs, message] of failed) {
      assert.throws(
        () => new KafkaProducer({ configs }),
        (/** @type {Error} */ e) => {
          assert.equal(e.constructor, KafkaError, `${what}: ${e}`);
          assert.equal(e.message, 'Failed to construct kafka producer', what);
          assert.ok(e.cause instanceof ConfigError, what);
          assert.equal(e.cause.message, message, what);
          return true;
        },
      );
    }
  },
  TIMEOUT,
);
