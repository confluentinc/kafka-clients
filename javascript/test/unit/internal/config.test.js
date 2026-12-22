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

// src/internal/config.ts: the binding has no ConfigDef table and checks no
// value (javascript/CLAUDE.md, JavaScript Binding Conventions, Configuration). It
// writes every value as the string the FFI takes, drops null and undefined,
// and passes every key to the core, which checks them with Java's messages.

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const path = require('node:path');

const { checkConfigs, configEntries: untypedEntries, decimal } = require('../../../dist/internal/config');
const { ConfigError } = require('@confluentinc/kafka-javascript/common/config');
const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { KafkaProducer } = require('@confluentinc/kafka-javascript/producer');
const { Admin } = require('@confluentinc/kafka-javascript/admin');

// The compiled JavaScript carries no signature: configEntries is typed by its source's.
const entriesAsBytes = /** @type {typeof import('../../../src/internal/config').configEntries} */ (untypedEntries);

/**
 * The `[key, value]` pairs as strings: configEntries hands the addon encodeLikeJava's bytes.
 *
 * @param {unknown} configs
 * @returns {Array<[string, string]>}
 */
function configEntries(configs) {
  return entriesAsBytes(configs, ['key.serializer', 'value.serializer']).map(([key, value]) => {
    assert.ok(Buffer.isBuffer(key) && Buffer.isBuffer(value));
    return [key.toString(), value.toString()];
  });
}

test('every value is written as a string: booleans, numbers, bigints, arrays and anything else', () => {
  assert.deepEqual(
    configEntries({
      'bootstrap.servers': 'localhost:9092',
      'enable.idempotence': true,
      'linger.ms': 5,
      'buffer.memory': 33554432n,
      // A long above 2^53 goes as its exact digits, for the core to check.
      'metadata.max.age.ms': 2n ** 62n,
      'compression.type': 'lz4',
      'interceptor.classes': ['a', 'b'],
      'batch.size': '16384',
      'not.a.producer.key': false,
      'another.unknown': 7,
      'a.bigint': 5n,
      'an.array': [1, 2n, 'x'],
      'an.object': {},
      'a.function': () => 1,
      kafkaJS: { brokers: ['localhost:9092'] },
    }),
    [
      ['bootstrap.servers', 'localhost:9092'],
      ['enable.idempotence', 'true'],
      ['linger.ms', '5'],
      ['buffer.memory', '33554432'],
      ['metadata.max.age.ms', '4611686018427387904'],
      ['compression.type', 'lz4'],
      ['interceptor.classes', 'a,b'],
      ['batch.size', '16384'],
      ['not.a.producer.key', 'false'],
      ['another.unknown', '7'],
      ['a.bigint', '5'],
      ['an.array', '1,2,x'],
      ['an.object', '[object Object]'],
      ['a.function', '() => 1'],
      ['kafkaJS', '[object Object]'],
    ],
  );
});

test('null and undefined leave the key unset, whatever its validator', () => {
  assert.deepEqual(
    configEntries({ 'client.id': null, acks: undefined, 'bootstrap.servers': null, 'compression.type': null, 'linger.ms': 0 }),
    [['linger.ms', '0']],
  );
});

test("configs is a plain object: a Map is refused, and a symbol key rejected with Java's ConfigError", () => {
  // Java's Map and Properties forms are one plain object: a Map's entries
  // aren't object keys, so it would otherwise be read as an object with none.
  for (const configs of [new Map([['acks', 'all']]), new Map()]) {
    assert.throws(() => configEntries(configs), { name: 'TypeError', message: 'configs must be a plain object, not a Map' });
  }
  assert.throws(() => configEntries(new /** A class whose instance is no plain object. */ (class Configs {})()), {
    name: 'TypeError',
    message: 'configs must be a plain object, not a class instance',
  });
  // @ts-expect-error a Map for the configs: the plain-object check throws TypeError
  assert.throws(() => new KafkaProducer({ configs: new Map([['bootstrap.servers', 'localhost:9092']]) }), {
    name: 'TypeError',
    message: 'configs must be a plain object, not a Map',
  });
  // An object without a prototype is a plain one.
  const bare = Object.create(null);
  bare.acks = 'all';
  assert.deepEqual(configEntries(bare), [['acks', 'all']]);
  // Java's Utils.castToStringObjectMap: a key that is not a string (a symbol)
  // is a ConfigError, checked before any value.
  assert.throws(() => configEntries({ [Symbol('k')]: 'x' }), {
    name: 'ConfigError',
    message: 'Invalid value x for configuration Symbol(k): Key must be a string.',
  });
  assert.throws(
    () => configEntries({ 'linger.ms': true, [Symbol('k')]: 'x' }),
    (e) => {
      assert.ok(e instanceof ConfigError);
      assert.equal(e.message, 'Invalid value x for configuration Symbol(k): Key must be a string.');
      return true;
    },
  );
  // KafkaProducerTest.testConstructorWithNotStringKey: through the
  // constructor, as Java's. Java's Properties form says "One or more keys is
  // not a string."; JS has one configs form, Java's Map one, whose text this is.
  assert.throws(
    () => new KafkaProducer({ configs: { 'bootstrap.servers': 'localhost:1', [Symbol('k')]: 'x' } }),
    (e) => {
      assert.ok(e instanceof ConfigError && e instanceof KafkaError, `${e}`);
      assert.equal(e.message, 'Invalid value x for configuration Symbol(k): Key must be a string.');
      return true;
    },
  );
  assert.throws(() => configEntries(null), { name: 'TypeError', message: 'configs must not be null' });
  assert.throws(() => configEntries([]), { name: 'TypeError', message: 'configs must be a plain object, not array' });
});

test('numbers are written in decimal, never in exponent form', () => {
  assert.deepEqual(configEntries({ 'metadata.max.age.ms': 1e21, 'not.a.key': 1e-7, 'other.key': -2.5e-8 }), [
    ['metadata.max.age.ms', '1000000000000000000000'],
    ['not.a.key', '0.0000001'],
    ['other.key', '-0.000000025'],
  ]);
  for (const [n, text] of [
    [0, '0'],
    [123.5, '123.5'],
    [1.25e22, '12500000000000000000000'],
    [1.5e-10, '0.00000000015'],
    [-1e21, '-1000000000000000000000'],
    [NaN, 'NaN'],
  ]) {
    assert.equal(decimal(n), text, String(n));
  }
});

test("a client's own serde keys never reach the core; the other client's, and every other key, do", () => {
  const make = () => ({ serialize: () => null });
  // A producer's.
  assert.deepEqual(
    configEntries({
      'key.serializer': make,
      'value.serializer': 'org.example.Serializer',
      'key.deserializer': 'org.example.D',
      'schema.registry.url': 'http://sr',
      a: 1,
    }),
    [
      ['key.deserializer', 'org.example.D'],
      ['schema.registry.url', 'http://sr'],
      ['a', '1'],
    ],
  );
  // A consumer's. A key a serde config function reads, such as
  // schema.registry.url, is a key like any other: the core lists it unused.
  assert.deepEqual(
    entriesAsBytes(
      { 'key.deserializer': make, 'value.deserializer': make, 'key.serializer': 'org.example.S', 'schema.registry.url': 'http://sr' },
      ['key.deserializer', 'value.deserializer'],
    ).map(([k, v]) => [k.toString(), v.toString()]),
    [
      ['key.serializer', 'org.example.S'],
      ['schema.registry.url', 'http://sr'],
    ],
  );
});

test('the checked configuration is a frozen copy, a __proto__ key a key', () => {
  const given = JSON.parse('{"__proto__": "x", "a": 1}');
  const checked = checkConfigs(given);
  assert.ok(Object.isFrozen(checked));
  assert.notEqual(checked, given);
  assert.equal(Object.getPrototypeOf(checked), Object.prototype);
  assert.deepEqual(Object.keys(checked), ['__proto__', 'a']);
  assert.deepEqual(configEntries(given), [
    ['__proto__', 'x'],
    ['a', '1'],
  ]);
});

test("the core checks the values, with Java's messages naming the key", () => {
  /** @type {Array<[import('@confluentinc/kafka-javascript/producer').ProducerConfigs, string]>} */
  const cases = [
    [{ 'linger.ms': true }, 'Invalid value true for configuration linger.ms: Not a number of type LONG'],
    [{ 'batch.size': 42.5 }, 'Invalid value 42.5 for configuration batch.size: Not a number of type INT'],
    // @ts-expect-error an object for a LONG: the core's type check throws ConfigError
    [{ 'linger.ms': {} }, 'Invalid value [object Object] for configuration linger.ms: Not a number of type LONG'],
    [{ 'linger.ms': 2n ** 63n }, 'Invalid value 9223372036854775808 for configuration linger.ms: Not a number of type LONG'],
    [{ 'enable.idempotence': 1 }, 'Invalid value 1 for configuration enable.idempotence: Expected value to be either true or false'],
    [{ acks: 5 }, 'Invalid value 5 for configuration acks: String must be one of: all, -1, 0, 1'],
  ];
  for (const [configs, message] of cases) {
    assert.throws(
      () => new KafkaProducer({ configs: { 'bootstrap.servers': 'localhost:1', ...configs } }),
      (e) => {
        assert.ok(e instanceof ConfigError);
        assert.ok(e instanceof KafkaError);
        assert.equal(e.message, message);
        return true;
      },
      message,
    );
  }
});

test('an unknown key, a kafkaJS block included, reaches the core, which builds the producer', async () => {
  // @ts-expect-error an object for a config value, which ConfigValue refuses: the run time writes it as text, [object Object]
  const producer = new KafkaProducer({
    configs: { 'bootstrap.servers': 'localhost:1', 'not.a.key': 'x', kafkaJS: { brokers: ['localhost:9092'] } },
  });
  await producer.close();
});

// One key of every type, SSL and SASL keys included; the values are in Java's
// validators' ranges.
const TYPED_KEYS = {
  'request.timeout.ms': 30000, // INT
  'metadata.max.age.ms': 300000n, // LONG
  'sasl.login.refresh.min.period.seconds': 60, // SHORT
  'sasl.login.refresh.window.factor': 0.8, // DOUBLE
  'sasl.mechanism': 'GSSAPI', // STRING
  'ssl.keystore.password': 'keystore-secret', // PASSWORD
  'ssl.enabled.protocols': ['TLSv1.2', 'TLSv1.3'], // LIST
  'client.id': 'typed-keys',
};

test('the producer takes a typed key of every type', async () => {
  const producer = new KafkaProducer({ configs: { 'bootstrap.servers': 'localhost:1', 'enable.idempotence': true, ...TYPED_KEYS } });
  await producer.close();
});

// The admin client takes the same keys, and its own: the gRPC server hands
// every value over as a string, so the typed values are checked here.
test('the admin client takes a typed key of every type', async () => {
  const admin = Admin.create({
    'bootstrap.servers': 'localhost:1',
    ...TYPED_KEYS,
    'enable.metrics.push': false, // BOOLEAN
    retries: 3, // INT
    'default.api.timeout.ms': 60000, // INT
    'retry.backoff.ms': 100n, // LONG
    'connections.max.idle.ms': 300000n, // LONG
    'metadata.recovery.strategy': 'rebootstrap', // STRING
  });
  // A wrong type is the core's ConfigError, as Java's parseType gives it.
  assert.throws(
    () => Admin.create({ 'bootstrap.servers': 'localhost:1', 'request.timeout.ms': true }),
    (/** @type {unknown} */ e) => {
      assert.ok(e instanceof ConfigError, String(e));
      assert.match(e.message, /request\.timeout\.ms/);
      return true;
    },
  );
  await admin.close();
});

test('an unsupported SASL mechanism is rejected by the core', () => {
  // PLAIN is the only SASL mechanism the core implements: under a SASL
  // security.protocol any other one, Java's GSSAPI default included, fails
  // the producer's construction with the core's ConfigError.
  assert.throws(
    () =>
      new KafkaProducer({
        configs: {
          'bootstrap.servers': 'localhost:1',
          'security.protocol': 'SASL_PLAINTEXT',
          'sasl.mechanism': 'SCRAM-SHA-256',
        },
      }),
    (e) => {
      assert.ok(e instanceof ConfigError);
      assert.equal(e.name, 'ConfigError');
      assert.equal(e.message, 'Invalid value SCRAM-SHA-256 for configuration sasl.mechanism: only PLAIN is supported by this client');
      return true;
    },
  );
  assert.throws(() => new KafkaProducer({ configs: { 'bootstrap.servers': 'localhost:1', 'security.protocol': 'SASL_SSL' } }), {
    name: 'ConfigError',
    message: 'Invalid value GSSAPI for configuration sasl.mechanism: only PLAIN is supported by this client',
  });
});

test('sasl.username and sasl.password are checked by the core', () => {
  // librdkafka's form of the credentials sasl.jaas.config holds. They are
  // not Java keys, so the binding passes them through as unknown keys and
  // the core checks them: one without the other, or either one beside
  // sasl.jaas.config, fails the producer's construction.
  const sasl = { 'bootstrap.servers': 'localhost:1', 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'PLAIN' };
  assert.throws(() => new KafkaProducer({ configs: { ...sasl, 'sasl.username': 'alice' } }), {
    name: 'ConfigError',
    message: 'sasl.username and sasl.password must be set',
  });
  assert.throws(
    () =>
      new KafkaProducer({
        configs: {
          ...sasl,
          'sasl.username': 'alice',
          'sasl.jaas.config': 'org.apache.kafka.common.security.plain.PlainLoginModule required;',
        },
      }),
    {
      name: 'ConfigError',
      message: 'sasl.username and sasl.password cannot be set together with sasl.jaas.config',
    },
  );
});

test('sasl.mechanisms is read as sasl.mechanism', () => {
  // librdkafka's name for sasl.mechanism. It is not a Java key, so the
  // binding passes it through as an unknown key and the core reads it as
  // sasl.mechanism: alone it names the mechanism, and beside sasl.mechanism
  // it must name the same one.
  const sasl = { 'bootstrap.servers': 'localhost:1', 'security.protocol': 'SASL_PLAINTEXT' };
  assert.throws(() => new KafkaProducer({ configs: { ...sasl, 'sasl.mechanisms': 'SCRAM-SHA-256' } }), {
    name: 'ConfigError',
    message: 'Invalid value SCRAM-SHA-256 for configuration sasl.mechanism: only PLAIN is supported by this client',
  });
  assert.throws(() => new KafkaProducer({ configs: { ...sasl, 'sasl.mechanisms': 'PLAIN', 'sasl.username': 'alice' } }), {
    name: 'ConfigError',
    message: 'sasl.username and sasl.password must be set',
  });
  assert.throws(() => new KafkaProducer({ configs: { ...sasl, 'sasl.mechanism': 'PLAIN', 'sasl.mechanisms': 'SCRAM-SHA-256' } }), {
    name: 'ConfigError',
    message: 'sasl.mechanism and sasl.mechanisms cannot name different mechanisms',
  });
});

test('an undefined SSL password is reported as unused', () => {
  // The core leaves ssl.keystore.password undefined (PEM is its only store
  // format, and Java rejects a store password with PEM), so a value set for
  // it is listed in the client's unused-configurations INFO line. The core
  // logs to stderr at the RUST_LOG level read when its first client is built,
  // so a fresh process builds the producer.
  const script = `
    const { KafkaProducer } = require('@confluentinc/kafka-javascript/producer');
    new KafkaProducer({ configs: { 'bootstrap.servers': 'localhost:1', 'security.protocol': 'PLAINTEXT', 'ssl.keystore.password': 'p' } })
      .close()
      .then(() => console.log('closed'));
  `;
  const r = spawnSync(process.execPath, ['-e', script], {
    cwd: path.join(__dirname, '..', '..', '..'),
    encoding: 'utf8',
    timeout: 120000,
    env: { ...process.env, RUST_LOG: 'info' },
  });
  assert.equal(r.status, 0, r.stderr);
  assert.equal(r.stdout, 'closed\n');
  assert.ok(r.stderr.includes("These configurations '[ssl.keystore.password]' were supplied but are not used yet."), r.stderr);
});

// KafkaProducerTest.testUnusedConfigs: Java asserts
// config.unused().contains(SslConfigs.SSL_PROTOCOL_CONFIG) for a PLAINTEXT
// producer, before and after building it; ProducerConfig.unused() is not
// translated, so the observable stand-in is AbstractConfig#logUnused's INFO
// line after the construction. ssl.protocol is a key the core defines, read
// only under SSL and SASL_SSL, so this catches a PLAINTEXT producer marking it
// used, which the undefined-password test above cannot.
test('an SSL key given to a PLAINTEXT producer is listed as unused', () => {
  const script = `
    const { KafkaProducer } = require('@confluentinc/kafka-javascript/producer');
    new KafkaProducer({ configs: { 'bootstrap.servers': 'localhost:1', 'ssl.protocol': 'TLS' } })
      .close()
      .then(() => console.log('closed'));
  `;
  const r = spawnSync(process.execPath, ['-e', script], {
    cwd: path.join(__dirname, '..', '..', '..'),
    encoding: 'utf8',
    timeout: 120000,
    env: { ...process.env, RUST_LOG: 'info' },
  });
  assert.equal(r.status, 0, r.stderr);
  assert.equal(r.stdout, 'closed\n');
  assert.ok(r.stderr.includes("These configurations '[ssl.protocol]' were supplied but are not used yet."), r.stderr);
});
