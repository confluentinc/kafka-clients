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

// Use case gone wrong: a mistake in the consumer's configuration, such as a
// value of the wrong type, out of range or not one of the choices, or a
// missing broker address. The constructor throws ConfigError with Java's
// message, which names the key and what it takes, so the application fails
// at startup rather than at its first poll. A misspelt key is the exception,
// as in Java: it is ignored, and the setting it meant keeps its default.
// Leaving group.protocol at its default, Java's classic protocol, fails too:
// this client supports only the consumer group protocol so far.

const assert = require('node:assert/strict');

const { UnsupportedOperationError } = require('@confluentinc/kafka-javascript');
const { ConfigError } = require('@confluentinc/kafka-javascript/common/config');
const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const {
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  nextBatch,
  produce,
  stringConsumer,
  track,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} ConsumerConfigs */

const it = useCaseTests('config mistakes');

/**
 * An application's configuration with `change` made: each key set, or removed
 * when its value is undefined. Unchecked, as a JavaScript application passes
 * it.
 *
 * @param {Record<string, unknown>} change
 * @returns {ConsumerConfigs}
 */
function mistaken(change) {
  /** @type {Record<string, unknown>} */
  const configs = { ...appConfigs(freshName('group')) };
  for (const [key, value] of Object.entries(change)) {
    if (value === undefined) delete configs[key];
    else configs[key] = value;
  }
  return /** @type {ConsumerConfigs} */ (configs);
}

/**
 * What the constructor does with `configs`: `constructed`, or the error it
 * throws as `Class: message`.
 *
 * @param {ConsumerConfigs} configs
 * @returns {string}
 */
function construct(configs) {
  try {
    track(new KafkaConsumer({ configs }));
    return 'constructed';
  } catch (error) {
    if (error instanceof ConfigError) return `ConfigError: ${error.message}`;
    if (error instanceof UnsupportedOperationError) return `UnsupportedOperationError: ${error.message}`;
    throw error;
  }
}

it(
  "a value of the wrong type, out of range or not one of the choices, no broker address, and timeouts the broker sets under the consumer group protocol: the constructor throws ConfigError with Java's message",
  async () => {
    /** @type {Record<string, Record<string, unknown>>} */
    const mistakes = {
      'a number in words': { 'max.poll.records': 'ten' },
      'yes for a boolean': { 'enable.auto.commit': 'yes' },
      'no records a poll': { 'max.poll.records': 0 },
      'a reset choice that does not exist': { 'auto.offset.reset': 'oldest' },
      'a security protocol that does not exist': { 'security.protocol': 'TLS' },
      'no broker address': { 'bootstrap.servers': undefined },
      'a session timeout': { 'session.timeout.ms': 10000 },
      'a session timeout and a heartbeat interval': { 'session.timeout.ms': 10000, 'heartbeat.interval.ms': 1000 },
    };
    const outcomes = Object.fromEntries(Object.entries(mistakes).map(([mistake, change]) => [mistake, construct(mistaken(change))]));
    // Java 4.4's messages, from ConfigDef and ConsumerConfig.
    assert.deepEqual(outcomes, {
      'a number in words': 'ConfigError: Invalid value ten for configuration max.poll.records: Not a number of type INT',
      'yes for a boolean': 'ConfigError: Invalid value yes for configuration enable.auto.commit: Expected value to be either true or false',
      'no records a poll': 'ConfigError: Invalid value 0 for configuration max.poll.records: Value must be at least 1',
      'a reset choice that does not exist':
        "ConfigError: Invalid value oldest for configuration auto.offset.reset: Invalid value `oldest` for configuration auto.offset.reset. The value must be either 'earliest', 'latest', 'none' or of the format 'by_duration:<PnDTnHnMn.nS.>'.",
      'a security protocol that does not exist':
        'ConfigError: Invalid value TLS for configuration security.protocol: String must be one of (case insensitive): SASL_SSL, PLAINTEXT, SSL, SASL_PLAINTEXT',
      'no broker address': 'ConfigError: Missing required configuration "bootstrap.servers" which has no default value.',
      'a session timeout': 'ConfigError: session.timeout.ms cannot be set when group.protocol=CONSUMER',
      'a session timeout and a heartbeat interval':
        'ConfigError: heartbeat.interval.ms, session.timeout.ms cannot be set when group.protocol=CONSUMER',
    });
  },
  TIMEOUT,
);

it(
  'a misspelt key is ignored, as in Java: the consumer starts, and the setting it meant keeps its default',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 10));

    // The application means max.poll.records: two records a poll.
    const misspelt = stringConsumer(mistaken({ 'max.poll.record': 2 }));
    await misspelt.subscribe([topic]);
    const batch = await nextBatch(misspelt);
    assert.ok(batch.count() > 2, `a batch of ${batch.count()} records: max.poll.records keeps its default of 500`);

    const spelt = stringConsumer(appConfigs(freshName('group'), { 'max.poll.records': 2 }));
    await spelt.subscribe([topic]);
    assert.equal((await nextBatch(spelt)).count(), 2);
  },
  TIMEOUT,
);

it(
  'group.protocol left at its default, classic, or set to it: the constructor says to set group.protocol=consumer, for a consumer with a group and one without',
  async () => {
    const unsupported =
      'UnsupportedOperationError: Classic group protocol is not yet supported in this client; set group.protocol=consumer (KIP-848).';
    assert.deepEqual(
      {
        'left out': construct(mistaken({ 'group.protocol': undefined })),
        classic: construct(mistaken({ 'group.protocol': 'classic' })),
        'left out, without a group': construct(mistaken({ 'group.protocol': undefined, 'group.id': undefined })),
      },
      { 'left out': unsupported, classic: unsupported, 'left out, without a group': unsupported },
    );
  },
  TIMEOUT,
);
