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

// The generated error hierarchy and the core -> JavaScript conversion
// (src/internal/errors.ts), as python/test/unit/test_errors.py checks the Python one:
// every class has the Java parent's class as its parent (both directions),
// lives in the folder of its Java package, carries its FFI id (private, as
// Python's `_ffi_id`) and no public field but `name`, `message` and `cause`,
// takes Java's message and cause constructor forms (both directions), and the
// conversion builds the class of the core's id with the fallback rules of
// python/confluent_kafka/_errors.py.

const assert = require('node:assert/strict');
const path = require('node:path');

// The own properties the engine gives every error: V8 its message and stack,
// and JavaScriptCore (Bun) also its line, column and source URL. A client
// error adds only `name` to them, and `cause` when it has one.
const ENGINE_OWN = Object.getOwnPropertyNames(new Error('m'));
/**
 * The sorted own property names of an error with the engine's and `added`.
 *
 * @param {...string} added the names the client adds
 * @returns {string[]} the names
 */
const ownNames = (...added) => [...new Set([...ENGINE_OWN, ...added])].sort();

const root = require('@confluentinc/kafka-javascript');
/**
 * The package of a src/ folder, by its own import path (no index re-exports another).
 *
 * @param {string} folder
 * @returns {Record<string, unknown>}
 */
const pkg = (folder) => require(folder === '' ? '@confluentinc/kafka-javascript' : `@confluentinc/kafka-javascript/${folder}`);
const common = {
  .../** @type {typeof import('@confluentinc/kafka-javascript/common')} */ (pkg('common')),
  config: /** @type {typeof import('@confluentinc/kafka-javascript/common/config')} */ (pkg('common/config')),
  errors: /** @type {typeof import('@confluentinc/kafka-javascript/common/errors')} */ (pkg('common/errors')),
  metrics: /** @type {typeof import('@confluentinc/kafka-javascript/common/metrics')} */ (pkg('common/metrics')),
  requests: /** @type {typeof import('@confluentinc/kafka-javascript/common/requests')} */ (pkg('common/requests')),
  protocol: { types: /** @type {typeof import('@confluentinc/kafka-javascript/common/protocol/types')} */ (pkg('common/protocol/types')) },
};
const producer = /** @type {typeof import('@confluentinc/kafka-javascript/producer')} */ (pkg('producer'));
const consumer = /** @type {typeof import('@confluentinc/kafka-javascript/consumer')} */ (pkg('consumer'));
const { ERRORS, FFI_NAMES } = require('../../../dist/internal/error_registry');
const {
  LOCAL_NULL_POINTER,
  UNKNOWN_SERVER_ERROR,
  classForFfiId,
  errorClasses,
  errorFfiId,
  fromNative,
} = require('../../../dist/internal/errors');
const { create: untypedCreate, ownFfiId, ownForms } = require('../../../dist/internal/throwable');

// The compiled JavaScript carries no signature: create is typed by its source's.
const create = /** @type {typeof import('../../../src/internal/throwable').create} */ (untypedCreate);

const { javaClass } = require('../../_java_source');

/** A form a class registered: its parameters, its message and its payload fields. @typedef {readonly [params: ReadonlyArray<string>, message: unknown, fields?: unknown]} ErrorForm */

const { KafkaError } = common;
const {
  ApiError,
  AuthenticationError,
  InvalidMetadataError,
  NotLeaderOrFollowerError,
  RetriableError,
  SaslAuthenticationError,
  TopicAuthorizationError,
  UnknownServerError,
} = common.errors;
const { ConfigError } = common.config;
const { IllegalArgumentError, IllegalStateError, NoSuchElementError, ExecutionError, IndexOutOfBoundsError } = root;

const BY_JAVA = new Map(ERRORS.map(([module, name, java]) => [java, require(path.join('../../../dist/internal', module))[name]]));
const JAVA_OF = new Map([...BY_JAVA].map(([java, cls]) => [cls, java]));

// The Java built-ins whose class extends JavaScript's RangeError.
const RANGE_ERRORS = new Set(['java.lang.IllegalArgumentException', 'java.lang.IndexOutOfBoundsException']);

// The Java built-ins' constructors (Java 11's; the JDK source is not in the
// tree), as the parameter sets of their message and cause forms.
const JDK_FOUR = [[], ['message'], ['message', 'cause'], ['cause']];
const JDK_FORMS = new Map([
  ['java.lang.IllegalStateException', JDK_FOUR],
  ['java.lang.IllegalArgumentException', JDK_FOUR],
  ['java.util.ConcurrentModificationException', JDK_FOUR],
  ['java.util.concurrent.TimeoutException', [[], ['message']]],
  ['java.lang.UnsupportedOperationException', JDK_FOUR],
  ['java.util.concurrent.ExecutionException', [['message', 'cause'], ['cause']]],
  ['java.util.NoSuchElementException', [[], ['message']]],
  ['java.lang.IndexOutOfBoundsException', [[], ['message']]],
  ['java.util.concurrent.CancellationException', [[], ['message']]],
]);
// The Java built-ins whose Java parent is another built-in with a class
// (Java 11's `CancellationException extends IllegalStateException`).
const JDK_PARENTS = new Map([['java.util.concurrent.CancellationException', 'java.lang.IllegalStateException']]);

/**
 * Whether Java parameter type `t` is the cause: a Throwable, whatever its class (InterruptedException).
 *
 * @param {string} t
 * @returns {boolean}
 */
function throwable(t) {
  return t === 'Throwable' || /Exception$/.test(t);
}

/**
 * The message and cause forms of Java class `fqn`: its public constructors
 * (protected too, of an abstract class) that take only a String and a
 * Throwable, as parameter sets, read from the Java index. A constructor with
 * any other parameter takes a payload and has no form.
 *
 * @param {string} fqn
 * @returns {Array<Array<string>>}
 */
function javaForms(fqn) {
  const jdk = JDK_FORMS.get(fqn);
  if (jdk !== undefined) return jdk;
  const cls = javaClass(fqn);
  const simple = cls.path[cls.path.length - 1];
  const visible = cls.abstract ? ['public', 'protected'] : ['public'];
  const ctors = cls.overloads.filter((o) => o.name === simple && o.return_type === null && visible.includes(o.visibility));
  /** @type {Array<Array<string>>} */
  const forms = [];
  for (const o of ctors) {
    if (o.deprecated) continue;
    const strings = o.params.filter((t) => t === 'String').length;
    const throwables = o.params.filter(throwable).length;
    if (strings + throwables !== o.params.length || strings > 1 || throwables > 1) continue;
    forms.push(o.params.map((t) => (t === 'String' ? 'message' : 'cause')));
  }
  // A class that declares no constructor has Java's implicit no-argument one.
  if (ctors.length === 0) forms.push([]);
  return forms;
}

/**
 * The fixed messages of Java class `fqn`'s constructors, from the Java index:
 * the form's parameter set (`message,cause`) -> the text of the string
 * literals its `super(...)` / `this(...)` call starts with
 * (`super("Failing batch since transaction was aborted")`).
 *
 * @param {string} fqn
 * @returns {Map<string, string>}
 */
function javaFixedTexts(fqn) {
  /** @type {Map<string, string>} */
  const texts = new Map();
  if (fqn.startsWith('java.')) return texts;
  const cls = javaClass(fqn);
  for (const o of cls.overloads) {
    if (o.fixed_message === undefined) continue;
    // A constructor with a payload has no form (javaForms), so no fixed message.
    if (!o.params.every((t) => t === 'String' || throwable(t))) continue;
    texts.set(o.params.map((t) => (t === 'String' ? 'message' : 'cause')).join(','), o.fixed_message);
  }
  return texts;
}

/**
 * Whether Java class `fqn` is abstract.
 *
 * @param {string} fqn
 * @returns {boolean}
 */
function isAbstract(fqn) {
  if (fqn.startsWith('java.')) return false;
  return javaClass(fqn).abstract;
}

/**
 * Whether a form is a message and cause form: no payload parameter.
 *
 * @param {ReadonlyArray<string>} params
 * @returns {boolean}
 */
function plainForm(params) {
  return params.every((p) => p === 'message' || p === 'cause');
}

/**
 * A form as a form error lists it: a one-parameter form of a message or a
 * cause as its value, any other as its options object (an error's payload is
 * given by name only, javascript/CLAUDE.md, JavaScript Binding Conventions, Errors).
 *
 * @param {ReadonlyArray<string>} params
 * @returns {string}
 */
function shapeOf(params) {
  return params.length > 1 || !plainForm(params) ? `({ ${params.join(', ')} })` : `(${params.join(', ')})`;
}

/**
 * The payload getters each class adds to its prototype, by Java class: Java's
 * public getters of the class (javaPayloadGetters), less those of a type the
 * client does not translate, and Java's toString() override.
 */
const PAYLOAD_MEMBERS = new Map([
  ['org.apache.kafka.common.errors.TopicAuthorizationException', ['unauthorizedTopics']],
  ['org.apache.kafka.common.errors.InvalidTopicException', ['invalidTopics']],
  ['org.apache.kafka.common.errors.GroupAuthorizationException', ['groupId']],
  ['org.apache.kafka.common.errors.ThrottlingQuotaExceededException', ['throttleTimeMs']],
  ['org.apache.kafka.common.errors.RecordTooLargeException', ['recordTooLargePartitions']],
  ['org.apache.kafka.common.errors.ResourceNotFoundException', ['resource']],
  ['org.apache.kafka.common.errors.DuplicateResourceException', ['resource']],
  ['org.apache.kafka.clients.consumer.OffsetOutOfRangeException', ['offsetOutOfRangePartitions', 'partitions']],
  ['org.apache.kafka.clients.consumer.NoOffsetForPartitionException', ['partitions']],
  ['org.apache.kafka.common.metrics.QuotaViolationException', ['metric', 'value', 'bound', 'toString']],
  ['org.apache.kafka.common.requests.CorrelationIdMismatchException', ['requestCorrelationId', 'responseCorrelationId']],
  ['org.apache.kafka.clients.consumer.LogTruncationException', ['divergentOffsets']],
  [
    'org.apache.kafka.common.errors.RecordDeserializationException',
    ['origin', 'topicPartition', 'offset', 'timestampType', 'timestamp', 'keyBuffer', 'valueBuffer', 'headers'],
  ],
]);

/**
 * Java's public instance methods of class `fqn` (getters and overrides), from the Java index.
 *
 * @param {string} fqn
 * @returns {Array<string>}
 */
function javaPayloadGetters(fqn) {
  if (fqn.startsWith('java.')) return [];
  const cls = javaClass(fqn);
  const simple = cls.path[cls.path.length - 1];
  return [
    ...new Set(cls.overloads.filter((o) => o.name !== simple && !o.static && o.visibility === 'public' && !o.abstract).map((o) => o.name)),
  ];
}

/**
 * An instance of `cls`, as the core reports one.
 *
 * @param {new (...args: never[]) => Error} cls
 * @returns {Error}
 */
function instance(cls) {
  return create(cls, 'm');
}

/**
 * The FQN of Java's `extends` parent of `fqn`, from the Java index: a JDK class (`RuntimeException`) in java.lang.
 *
 * @param {string} fqn
 * @returns {string}
 */
function javaParent(fqn) {
  const cls = javaClass(fqn);
  assert.ok(cls.supertypes.length > 0, `${fqn} has no extends clause`);
  const resolved = cls.supertype_fqns[0];
  if (resolved !== null) return resolved;
  const parent = cls.supertypes[0];
  return parent.includes('.') ? parent : `java.lang.${parent}`;
}

/**
 * The src/ folder of a Java package: `clients` dropped, `java.*` at the root.
 *
 * @param {string} fqn
 * @returns {string}
 */
function folderOf(fqn) {
  const pkg = fqn.slice(0, fqn.lastIndexOf('.'));
  if (pkg.startsWith('java.')) return '';
  return pkg
    .replace(/^org\.apache\.kafka\./, '')
    .replace(/^clients\./, '')
    .split('.')
    .join('/');
}

test("every Java class has its class, whose parent is the Java parent's class", () => {
  assert.equal(BY_JAVA.size, 176);
  for (const [java, cls] of BY_JAVA) {
    const parent = Object.getPrototypeOf(cls);
    const jdkParent = JDK_PARENTS.get(java);
    if (jdkParent !== undefined) {
      assert.equal(parent, BY_JAVA.get(jdkParent), java);
      continue;
    }
    if (java.startsWith('java.') || java === 'org.apache.kafka.common.KafkaException') {
      // JavaScript has no RuntimeException: the chains start at Error, or at
      // RangeError for a value out of its range.
      assert.equal(parent, RANGE_ERRORS.has(java) ? RangeError : Error, java);
      continue;
    }
    const javaParentFqn = javaParent(java);
    assert.equal(parent, BY_JAVA.get(javaParentFqn), `${java} extends ${javaParentFqn}`);
  }
});

test('every error class the package defines is a generated one', () => {
  // Walk every import path of the package for Error subclasses: none is
  // invented. No index re-exports another, so each path is visited.
  /** @type {Set<unknown>} */
  const found = new Set();
  /** @param {object} ns */
  const visit = (ns) => {
    for (const value of Object.values(ns)) {
      if (typeof value === 'function' && value.prototype instanceof Error) found.add(value);
      else if (value !== null && typeof value === 'object' && !Array.isArray(value)) visit(value);
    }
  };
  const { exports } = require('../../../package.json');
  for (const entry of Object.keys(exports)) visit(pkg(entry === '.' ? '' : entry.slice('./'.length)));
  assert.deepEqual(new Set(errorClasses()), found);
});

test('a class keeps its Java name with the Exception suffix as Error, in the folder of its Java package', () => {
  for (const [module, name, java] of ERRORS) {
    const simple = java.slice(java.lastIndexOf('.') + 1);
    assert.equal(name, simple.endsWith('Exception') ? `${simple.slice(0, -'Exception'.length)}Error` : simple, java);
    const folder = folderOf(java);
    const stem = name.replace(/(?<=[a-z0-9])(?=[A-Z])/g, '_').toLowerCase();
    assert.equal(module, `../${folder === '' ? '' : `${folder}/`}${stem}`, java);
    // Exported by its folder's package.
    assert.equal(pkg(folder.split('/').filter(Boolean).join('/'))[name], BY_JAVA.get(java), `${name} is not exported by its package`);
    assert.equal(BY_JAVA.get(java).name, name);
  }
  assert.equal(producer.BufferExhaustedError.name, 'BufferExhaustedError');
  assert.equal(common.InvalidRecordError.name, 'InvalidRecordError');
  assert.equal(common.requests.CorrelationIdMismatchError.name, 'CorrelationIdMismatchError');
  assert.equal(common.protocol.types.SchemaError.name, 'SchemaError');
  assert.equal(consumer.CommitFailedError.name, 'CommitFailedError');
  // The two suffixless Java exceptions keep their names.
  assert.equal(common.errors.InvalidRegularExpression.name, 'InvalidRegularExpression');
});

test('the Java built-ins are at the root and are not KafkaErrors', () => {
  for (const cls of [
    IllegalStateError,
    NoSuchElementError,
    ExecutionError,
    root.ConcurrentModificationError,
    root.TimeoutError,
    root.UnsupportedOperationError,
  ]) {
    assert.equal(Object.getPrototypeOf(cls), Error, cls.name);
    assert.ok(!(instance(cls) instanceof KafkaError), cls.name);
  }
  // IllegalArgumentError and IndexOutOfBoundsError are JavaScript's RangeError.
  for (const cls of [IllegalArgumentError, IndexOutOfBoundsError]) {
    assert.equal(Object.getPrototypeOf(cls), RangeError, cls.name);
    const e = new cls('x');
    assert.ok(e instanceof RangeError && e instanceof Error && !(e instanceof KafkaError), cls.name);
    assert.equal(e.name, cls.name);
  }
  // The java.util.concurrent TimeoutException is not Kafka's.
  assert.notEqual(root.TimeoutError, common.errors.TimeoutError);
  assert.ok(new common.errors.TimeoutError('t') instanceof RetriableError);
  assert.ok(common.requests.CorrelationIdMismatchError.prototype instanceof IllegalStateError);
});

test("every class's own FFI id names its class, and the id table is a bijection", () => {
  const ids = new Map();
  for (const cls of errorClasses()) {
    const id = ownFfiId(cls);
    if (id === undefined || cls === KafkaError) continue;
    assert.ok(!ids.has(id), `${cls.name} and ${ids.get(id)?.name} share ${id}`);
    ids.set(id, cls);
    assert.equal(classForFfiId(id), cls);
    const e = fromNative({ code: id, message: 'm', apiError: true });
    assert.equal(e.constructor, cls, cls.name);
    assert.equal(e.name, cls.name);
    assert.equal(e.message, 'm');
    assert.equal(errorFfiId(e), id, cls.name);
    assert.equal(errorFfiId(instance(cls)), id, cls.name);
  }
  assert.equal(ids.size, 166);
  // Every FFI id but NONE and the Rust-only LOCAL_CALLBACK and LOCAL_NULL_POINTER has a class.
  const rustOnly = new Set(['NONE', 'LOCAL_CALLBACK', 'LOCAL_NULL_POINTER']);
  const named = [...FFI_NAMES].filter(([, n]) => !rustOnly.has(n)).map(([v]) => v);
  assert.deepEqual(
    [...ids.keys()].sort((a, b) => a - b),
    named.sort((a, b) => a - b),
  );
});

test('the base carries UNKNOWN_SERVER_ERROR, which UnknownServerError owns', () => {
  assert.equal(UNKNOWN_SERVER_ERROR, -1);
  assert.equal(ownFfiId(KafkaError), -1);
  assert.equal(classForFfiId(-1), UnknownServerError);
  assert.equal(FFI_NAMES.get(-1), 'UNKNOWN_SERVER_ERROR');
  assert.equal(errorFfiId(new KafkaError('x')), -1);
});

test('the built-ins the core does not model have no id', () => {
  for (const cls of [NoSuchElementError, IndexOutOfBoundsError, ExecutionError]) {
    assert.equal(ownFfiId(cls), undefined, cls.name);
    // The gRPC server reports them as UNKNOWN_SERVER_ERROR, as Python's to_ffi_id.
    assert.equal(errorFfiId(instance(cls)), -1);
  }
  assert.equal(errorFfiId(new IllegalStateError('s')), -4);
  assert.equal(FFI_NAMES.get(-4), 'LOCAL_ILLEGAL_STATE');
  assert.equal(errorFfiId(new IllegalArgumentError('a')), -3);
  // Anything that is not an error of the client's has none.
  for (const other of [new TypeError('t'), new Error('e'), { code: 7 }, null, 'x']) {
    assert.equal(errorFfiId(other), undefined);
  }
});

test('an error has no public field but name, message and cause: classify with instanceof', () => {
  for (const cls of errorClasses()) {
    const e = instance(cls);
    assert.deepEqual(Object.keys(e), [], cls.name);
    for (const gone of ['code', 'errorName', 'retriable', 'apiError']) {
      assert.ok(!(gone in e), `${cls.name}.${gone}`);
      assert.ok(!(gone in cls), `${cls.name}.${gone} (static)`);
    }
    assert.deepEqual(Object.getOwnPropertyNames(e).sort(), ownNames('name'), cls.name);
    // Java's payload getters are methods over private fields.
    const java = JAVA_OF.get(cls);
    assert.ok(java !== undefined, cls.name);
    const payload = PAYLOAD_MEMBERS.get(java) ?? [];
    assert.deepEqual(Object.getOwnPropertyNames(cls.prototype).sort(), ['constructor', ...payload].sort(), cls.name);
    // Every Java public method the class declares is a member, but Java's
    // fillInStackTrace() (a JVM stack-trace override JavaScript has no
    // counterpart of), and an abstract base's abstract getter, which has no
    // body.
    const untranslated = new Set(['fillInStackTrace']);
    if (isAbstract(java)) continue;
    for (const m of javaPayloadGetters(java)) {
      if (!untranslated.has(m)) assert.ok(payload.includes(m), `${cls.name}.${m}`);
    }
  }
  const withCause = create(KafkaError, 'm', null);
  assert.deepEqual(Object.getOwnPropertyNames(withCause).sort(), ownNames('cause', 'name'));
});

test("every class takes Java's message and cause forms, both ways", () => {
  for (const cls of errorClasses()) {
    const java = JAVA_OF.get(cls);
    assert.ok(java !== undefined, cls.name);
    /** @type {ReadonlyArray<ErrorForm>} */
    const own = ownForms(cls) ?? [];
    const forms = own.map(([params]) => params).filter(plainForm);
    assert.deepEqual(forms.map((f) => f.join(',')).sort(), [...new Set(javaForms(java).map((f) => f.join(',')))].sort(), java);
  }
});

test("each form gives Java's message and cause, and a call no form takes is refused with the exact message", () => {
  const cause = new TopicAuthorizationError('inner');
  for (const cls of errorClasses()) {
    const java = JAVA_OF.get(cls);
    assert.ok(java !== undefined, cls.name);
    // An abstract base refuses to be constructed (the test below), but its
    // forms are what a subclass takes: check them through a throwaway one.
    const target = isAbstract(java) ? /** A throwaway subclass of the abstract base. */ class Sub extends cls {} : cls;
    /** @type {ReadonlyArray<ErrorForm>} */
    const registered = ownForms(cls) ?? [];
    if (registered.length === 0) {
      assert.throws(() => new target({ message: 'm' }), {
        name: 'TypeError',
        message: `${cls.name} cannot be constructed: its Java constructors take a type the client does not translate yet`,
      });
      continue;
    }
    const list = [...registered]
      .map(([params]) => params)
      .sort((a, b) => a.length - b.length)
      .map(shapeOf)
      .join(', ');
    for (const [params, message] of registered) {
      // A payload form is checked by the payload tests (test/unit/internal/payload.test.js).
      if (!plainForm(params)) continue;
      const args = {};
      if (params.includes('message')) args.message = 'm';
      if (params.includes('cause')) args.cause = cause;
      const e = new target(args);
      assert.ok(e instanceof cls && e.name === target.name, cls.name);
      // Java's message, from Java's source, not from the generated table: a
      // fixed text where the constructor passes one, else the message, the
      // cause's toString() for (cause), Java's null ('') for ().
      /** @type {string | undefined} */
      const fixed = javaFixedTexts(java).get(params.join(','));
      /** @type {string} */
      const want =
        fixed !== undefined ? fixed : params.includes('message') ? 'm' : params.includes('cause') ? 'TopicAuthorizationError: inner' : '';
      assert.equal(e.message, want, `${cls.name}(${params})`);
      if (params.includes('cause')) assert.equal(e.cause, cause);
      else assert.ok(!Object.hasOwn(e, 'cause'), `${cls.name}(${params})`);
    }
    for (const missing of [['message', 'cause'], ['message'], ['cause'], []]) {
      if (registered.some(([params]) => params.join() === missing.join())) continue;
      const args = Object.fromEntries(missing.map((p) => [p, p === 'cause' ? cause : 'm']));
      assert.throws(
        () => (missing.length === 0 ? new target() : new target(args)),
        {
          name: 'IllegalArgumentError',
          message: `${cls.name}() takes one of ${list}; got (${missing.join(', ')})`,
        },
        `${cls.name}(${missing})`,
      );
    }
  }
});

test('the abstract bases are Java-abstract, have no id and cannot be constructed', () => {
  const abstract = [...BY_JAVA].filter(([java]) => isAbstract(java));
  assert.deepEqual(abstract.map(([, cls]) => cls.name).sort(), [
    'ApplicationRecoverableError',
    'InvalidMetadataError',
    'InvalidOffsetError',
    'RefreshRetriableError',
    'RetriableError',
  ]);
  for (const [, cls] of abstract) {
    assert.equal(ownFfiId(cls), undefined);
    assert.throws(() => new cls('x'), {
      name: 'TypeError',
      message: `${cls.name} is an abstract catch-only base; it is never thrown directly`,
    });
  }
  /** A user's subclass of an abstract base. */
  class Mine extends RetriableError {}
  const mine = new Mine('a subclass of an abstract base');
  assert.equal(mine.message, 'a subclass of an abstract base');
  assert.equal(mine.name, 'Mine');
  assert.ok(mine instanceof RetriableError && mine instanceof ApiError);
  // A user's subclass takes the forms of its nearest generated class, and
  // reports the id of its nearest class with one (ApiError's: an abstract
  // base has none).
  assert.equal(new Mine().message, '');
  // @ts-expect-error an unknown key: the form check throws IllegalArgumentError
  assert.throws(() => new Mine({ reason: 'r' }), {
    name: 'IllegalArgumentError',
    message: 'RetriableError() takes one of (), (message), (cause), ({ message, cause }); got (reason)',
  });
  assert.equal(errorFfiId(mine), ownFfiId(ApiError));
  /** A user's subclass of Kafka's TimeoutError. */
  class MyTimeout extends common.errors.TimeoutError {}
  assert.equal(errorFfiId(new MyTimeout('t')), 7);
});

test("the instanceof chain is Java's extends chain", () => {
  const e = new SaslAuthenticationError('bad credentials');
  for (const cls of [SaslAuthenticationError, AuthenticationError, ApiError, KafkaError, Error]) {
    assert.ok(e instanceof cls, cls.name);
  }
  assert.ok(!(e instanceof RetriableError));
  assert.equal(e.name, 'SaslAuthenticationError');
  assert.equal(errorFfiId(e), 58);
  const n = new NotLeaderOrFollowerError('no leader');
  assert.ok(n instanceof InvalidMetadataError && n instanceof RetriableError && n instanceof ApiError);
  // A ConfigException is a KafkaException, not an ApiException.
  const c = new ConfigError('c');
  assert.ok(c instanceof KafkaError && !(c instanceof ApiError));
  assert.equal(errorFfiId(c), -10);
});

test("the constructors are Java's message and cause, by name or bare", () => {
  assert.equal(new KafkaError('m').message, 'm');
  assert.equal(new KafkaError({ message: 'm' }).message, 'm');
  assert.equal(new KafkaError(null).message, '');
  assert.equal(new KafkaError({ message: null }).message, '');
  assert.equal(new KafkaError().message, '');
  // undefined is never "not given", where Java has a no-argument form too.
  // @ts-expect-error undefined for the message: the undefined check throws TypeError
  assert.throws(() => new KafkaError(undefined), {
    name: 'TypeError',
    message: "message must not be undefined. Leave the argument out, or pass null for Java's null",
  });
  const cause = new TopicAuthorizationError('inner');
  const withCause = new KafkaError({ message: 'outer', cause });
  assert.equal(withCause.message, 'outer');
  assert.equal(withCause.cause, cause);
  // Java's (Throwable cause): the message is cause.toString(), JavaScript's String(cause).
  for (const causeOnly of [new KafkaError({ cause }), new KafkaError(cause)]) {
    assert.equal(causeOnly.message, 'TopicAuthorizationError: inner');
    assert.equal(causeOnly.cause, cause);
  }
  assert.equal(new KafkaError({ cause: null }).message, '');
  assert.equal(new KafkaError({ cause: null }).cause, null);
  assert.equal(new KafkaError({ message: 'm', cause: null }).cause, null);
  assert.ok(!Object.hasOwn(new KafkaError('m'), 'cause'));
  assert.equal(new KafkaError('m').cause, undefined);
  // A cause on its own is an Error; with no message form of its own, null too.
  assert.equal(new ExecutionError(cause).message, 'TopicAuthorizationError: inner');
  assert.equal(new ExecutionError(null).cause, null);
  assert.equal(new ExecutionError({ message: 'x', cause }).message, 'x');
  // @ts-expect-error a message alone, which ExecutionError has no form for: the form check throws IllegalArgumentError
  assert.throws(() => new ExecutionError('x'), {
    name: 'IllegalArgumentError',
    message: 'ExecutionError() takes one of (cause), ({ message, cause }); got a string',
  });
  // @ts-expect-error no argument, which ExecutionError has no form for: the form check throws IllegalArgumentError
  assert.throws(() => new ExecutionError(), {
    name: 'IllegalArgumentError',
    message: 'ExecutionError() takes one of (cause), ({ message, cause }); got ()',
  });
  // @ts-expect-error a number: the form check throws IllegalArgumentError
  assert.throws(() => new KafkaError(5), {
    name: 'IllegalArgumentError',
    message: 'KafkaError() takes one of (), (message), (cause), ({ message, cause }); got a number',
  });
  // @ts-expect-error a number for the message: the type check throws TypeError
  assert.throws(() => new KafkaError({ message: 5 }), { name: 'TypeError', message: 'message must be a string, not number' });
  // @ts-expect-error undefined for the message key: the undefined check throws TypeError
  assert.throws(() => new KafkaError({ message: undefined }), {
    name: 'TypeError',
    message: "message must not be undefined. Leave the key out, or pass null for Java's null",
  });
  // @ts-expect-error an unknown key: the form check throws IllegalArgumentError
  assert.throws(() => new KafkaError({ message: 'm', reason: 'r' }), {
    name: 'IllegalArgumentError',
    message: 'KafkaError() takes one of (), (message), (cause), ({ message, cause }); got (message, reason)',
  });
  // The ES2022 `new Error(message, { cause })`, and any second argument, is
  // the form check's error, listing the class's forms.
  // @ts-expect-error a second argument: the form check throws IllegalArgumentError
  assert.throws(() => new KafkaError('m', { cause }), {
    name: 'IllegalArgumentError',
    message: 'KafkaError() takes one of (), (message), (cause), ({ message, cause }); got 2 arguments',
  });
  // @ts-expect-error a second argument: the form check throws IllegalArgumentError
  assert.throws(() => new KafkaError({ message: 'm' }, undefined), {
    name: 'IllegalArgumentError',
    message: 'KafkaError() takes one of (), (message), (cause), ({ message, cause }); got 2 arguments',
  });
  // @ts-expect-error three arguments: the form check throws IllegalArgumentError
  assert.throws(() => new TopicAuthorizationError('m', cause, 3), {
    name: 'IllegalArgumentError',
    message:
      'TopicAuthorizationError() takes one of ({ unauthorizedTopics }), (message), ({ message, unauthorizedTopics }); got 3 arguments',
  });
  // @ts-expect-error a second argument: the form check throws IllegalArgumentError
  assert.throws(() => new common.errors.CoordinatorNotAvailableError('m', cause), {
    name: 'IllegalArgumentError',
    message: 'CoordinatorNotAvailableError() takes one of (message), ({ message, cause }); got 2 arguments',
  });
  // @ts-expect-error a second argument: the form check throws IllegalArgumentError
  assert.throws(() => new IllegalStateError('m', cause), {
    name: 'IllegalArgumentError',
    message: 'IllegalStateError() takes one of (), (message), (cause), ({ message, cause }); got 2 arguments',
  });
  // A form Java does not have is refused: TopicAuthorizationException has no
  // (String, Throwable) constructor.
  // @ts-expect-error a form Java does not have: the form check throws IllegalArgumentError
  assert.throws(() => new TopicAuthorizationError({ message: 'm', cause }), {
    name: 'IllegalArgumentError',
    message:
      'TopicAuthorizationError() takes one of ({ unauthorizedTopics }), (message), ({ message, unauthorizedTopics }); got (message, cause)',
  });
  // Java's own messages, pinned in full (python/test/unit/test_errors.py's
  // test_constructors_with_a_literal_message).
  assert.equal(new common.errors.TransactionAbortedError().message, 'Failing batch since transaction was aborted');
  assert.equal(
    new common.errors.CorruptRecordError().message,
    'This message has failed its CRC checksum, exceeds the valid size, has a null key for a compacted topic, or is otherwise corrupt.',
  );
  assert.equal(new common.errors.CorruptRecordError(cause).message, 'TopicAuthorizationError: inner');
  assert.equal(new ApiError(cause).message, 'TopicAuthorizationError: inner');
  assert.equal(
    new consumer.CommitFailedError().message,
    'Commit cannot be completed since the group has already rebalanced and assigned the partitions to another member. ' +
      'This means that the time between subsequent calls to poll() was longer than the configured max.poll.interval.ms, ' +
      'which typically implies that the poll loop is spending too much time message processing. You can address this ' +
      'either by increasing max.poll.interval.ms or by reducing the maximum size of batches returned in poll() with ' +
      'max.poll.records.',
  );
  assert.equal(
    new consumer.RetriableCommitFailedError(cause).message,
    'Offset commit failed with a retriable exception. You should retry committing the latest consumed offsets.',
  );
  assert.equal(new consumer.RetriableCommitFailedError(cause).cause, cause);
  assert.ok(new consumer.CommitFailedError().message.startsWith('Commit cannot be completed since the group has already rebalanced'));
  assert.equal(new consumer.CommitFailedError('mine').message, 'mine');
  // A class whose every Java constructor takes a payload takes it by name only.
  // @ts-expect-error a message alone, which LogTruncationError has no form for: the form check throws IllegalArgumentError
  assert.throws(() => new consumer.LogTruncationError('m'), {
    name: 'IllegalArgumentError',
    message:
      'LogTruncationError() takes one of ({ fetchOffsets, divergentOffsets }), ({ message, fetchOffsets, divergentOffsets }); got a string',
  });
  assert.equal(Object.keys(new KafkaError('m')).includes('name'), false);
});

/**
 * Whether `error`'s stack has a frame, and its first frame is not in throwable.ts (the caller's).
 *
 * @param {Error} error
 * @param {string} what
 * @returns {asserts error is Error & {stack: string}}
 */
function assertCallerFrames(error, what) {
  assert.ok(error.stack !== undefined, `${what}: no stack`);
  const frames = error.stack.split('\n').filter((line) => line.trimStart().startsWith('at '));
  assert.ok(frames.length > 0, `${what}: no stack frame in ${error.stack}`);
  assert.ok(!frames[0].includes('throwable'), `${what}: the first frame is create's own: ${frames[0]}`);
}

test("errors built without their constructor keep the caller's stack frames", async () => {
  // A core error, built by fromNative (as the addon does).
  const core = fromNative({ code: 29, message: 'denied', apiError: true });
  assertCallerFrames(core, 'fromNative');
  assert.match(core.stack, /errors\.test\.js/);
  // A form error of the matcher.
  let form;
  try {
    // @ts-expect-error an unknown key: the form check throws IllegalArgumentError
    new producer.ProducerRecord({ topik: 't', value: 'v' });
  } catch (e) {
    form = e;
  }
  assert.ok(form instanceof IllegalArgumentError);
  assertCallerFrames(form, 'a form error');
  assert.match(form.stack, /errors\.test\.js/);
  // A closed producer's IllegalStateError.
  const p = new producer.KafkaProducer({ 'bootstrap.servers': 'localhost:1' });
  await p.close();
  const closed = await p.send(new producer.ProducerRecord({ topic: 't', value: Buffer.from('v') })).then(
    () => null,
    (e) => e,
  );
  assert.ok(closed instanceof IllegalStateError);
  assertCallerFrames(closed, 'a closed producer');
  assert.match(closed.stack, /kafka_producer/);
  // The own property names are unchanged.
  assert.deepEqual(Object.getOwnPropertyNames(core).sort(), ownNames('name'));
  assert.deepEqual(Object.getOwnPropertyNames(form).sort(), ownNames('name'));
});

test('fromNative: an unknown id constructs the base KafkaError', () => {
  const e = fromNative({ code: 999999, message: 'some message', apiError: false });
  assert.equal(e.constructor, KafkaError);
  assert.equal(e.message, 'some message');
  // The instance keeps the core's id, which its class does not have.
  assert.equal(errorFfiId(e), 999999);
  assert.ok(!('code' in e));
});

test("fromNative: LOCAL_NULL_POINTER is JavaScript's own TypeError, as Python's", () => {
  // Java's NullPointerException for a NULL mandatory argument has no class.
  assert.equal(FFI_NAMES.get(LOCAL_NULL_POINTER), 'LOCAL_NULL_POINTER');
  const cause = { code: 7, message: 'inner', apiError: true };
  const e = fromNative({ code: LOCAL_NULL_POINTER, message: 'topic must not be null', apiError: false, cause });
  assert.equal(e.constructor, TypeError);
  assert.ok(!(e instanceof KafkaError));
  assert.equal(e.message, 'topic must not be null');
  assert.equal(e.cause.constructor, common.errors.TimeoutError);
  assert.equal(e.cause.message, 'inner');
  assert.equal(fromNative({ code: LOCAL_NULL_POINTER, message: 'm' }).cause, undefined);
});

test('fromNative: -1 is UnknownServerError for an ApiException, else the bare KafkaError', () => {
  const api = fromNative({ code: -1, message: 'boom', apiError: true });
  assert.equal(api.constructor, UnknownServerError);
  assert.equal(errorFfiId(api), -1);
  const bare = fromNative({ code: -1, message: 'boom', apiError: false });
  assert.equal(bare.constructor, KafkaError);
  assert.equal(errorFfiId(bare), -1);
});

test('fromNative chains the core cause and keeps what the core reported', () => {
  const e = fromNative({ code: -1, message: 'outer', apiError: false, cause: { code: 29, message: 'inner', apiError: true } });
  assert.equal(e.message, 'outer');
  // TopicAuthorizationException has no (message, cause) form, yet the core's error keeps its cause.
  assert.ok(e.cause instanceof TopicAuthorizationError);
  assert.equal(e.cause.message, 'inner');
  assert.equal(errorFfiId(e.cause), 29);
  const t = fromNative({ code: 29, message: 'denied', apiError: true, cause: { code: 7, message: 'inner', apiError: true } });
  assert.equal(t.constructor, TopicAuthorizationError);
  assert.equal(t.cause.constructor, common.errors.TimeoutError);
  // A class with no form at all is built from the core too.
  const q = fromNative({ code: ownFfiId(common.metrics.QuotaViolationError), message: 'quota', apiError: false });
  assert.equal(q.constructor, common.metrics.QuotaViolationError);
  assert.equal(q.message, 'quota');
  const s = fromNative({ code: 58, message: 'Authentication failed', apiError: true });
  assert.ok(s instanceof SaslAuthenticationError && s instanceof AuthenticationError);
  // Not plain objects: returned as they are.
  const already = new Error('x');
  assert.equal(fromNative(already), already);
  assert.equal(fromNative(null), null);
});

test("the gRPC server maps the client's errors by their private FFI id, the Java built-ins included", () => {
  // grpc_translate.js (the multilanguage harness's JS server) tells the client's
  // errors from its own by errorFfiId: a binding-thrown IllegalArgumentError
  // crosses with its code -3 and the client's message unprefixed, as
  // python/grpc_translate.py does. Here, not in test/static: it loads the
  // addon through dist/producer.
  const { kafkaErrorToProto } = require('../../../grpc-server/grpc_translate');
  const message = 'Invalid timestamp: -5. Timestamp should always be non-negative or null.';
  assert.deepEqual(kafkaErrorToProto(new IllegalArgumentError(message)), { code: -3, message });
  assert.deepEqual(kafkaErrorToProto(new IllegalStateError('closed')), { code: -4, message: 'closed' });
  assert.deepEqual(kafkaErrorToProto(new SaslAuthenticationError('auth')), { code: 58, message: 'auth' });
  // An error the core reported crosses with the core's id, an unknown one included.
  assert.deepEqual(kafkaErrorToProto(fromNative({ code: 999999, message: 'odd', apiError: false })), { code: 999999, message: 'odd' });
  // A bare KafkaError shares -1 with UnknownServerError; the bit tells them apart.
  assert.deepEqual(kafkaErrorToProto(fromNative({ code: -1, message: 'bare', apiError: false })), {
    code: -1,
    message: 'bare',
    bare_kafka_error: true,
  });
  // A Java built-in with no id of its own crosses as -1 too, but is no KafkaError.
  assert.deepEqual(kafkaErrorToProto(new ExecutionError({ message: 'e', cause: null })), { code: -1, message: 'e' });
  // Anything else is the server's own failure.
  assert.deepEqual(kafkaErrorToProto(new TypeError('bad')), { code: -4, message: 'js server: TypeError: bad' });
});

test("the gRPC server sends a failed future's delivery error, the cause of get()'s ExecutionError", () => {
  const { futureError, kafkaErrorToProto } = require('../../../grpc-server/grpc_translate');
  const delivery = fromNative({ code: 7, message: 'Expiring 1 record(s)', apiError: true });
  assert.equal(futureError(new ExecutionError({ cause: delivery })), delivery);
  assert.deepEqual(kafkaErrorToProto(futureError(new ExecutionError(delivery))), { code: 7, message: 'Expiring 1 record(s)' });
  // An ExecutionError with no cause, and any other error, cross as they are.
  const bare = new ExecutionError({ message: 'e', cause: null });
  assert.equal(futureError(bare), bare);
  const other = new TypeError('bad');
  assert.equal(futureError(other), other);
});

test("every error class's form error lists its forms as JavaScript calls them, by count, ties in Java order", () => {
  let checked = 0;
  for (const cls of errorClasses()) {
    const forms = ownForms(cls);
    if (forms === undefined || forms.length === 0) continue;
    // An abstract base's forms are its subclasses': check them through one.
    const java = JAVA_OF.get(cls);
    assert.ok(java !== undefined, cls.name);
    const target = isAbstract(java) ? /** A throwaway subclass of the abstract base. */ class Sub extends cls {} : cls;
    const shapes = [...forms]
      .map(([params]) => params)
      .sort((a, b) => a.length - b.length)
      .map(shapeOf);
    assert.throws(
      () => new target({ message: null }, null),
      {
        name: 'IllegalArgumentError',
        message: `${cls.name}() takes one of ${shapes.join(', ')}; got 2 arguments`,
      },
      cls.name,
    );
    checked += 1;
  }
  assert.ok(checked > 50, `${checked} classes`);
});

// Java's Throwable#getCause on each link; the core's error.rs
// source_is_universal_and_readable: a chain keeps every link, built in
// JavaScript or reported by the core (fromNative converts cause recursively).
test('a cause chain keeps every link, whether built or reported by the core', () => {
  const { SerializationError } = require('@confluentinc/kafka-javascript/common/errors');
  const inner = new IllegalArgumentError('not utf-8');
  const mid = new SerializationError({ message: 'bad bytes', cause: inner });
  const outer = new KafkaError({ message: 'outer', cause: mid });
  assert.equal(outer.cause, mid);
  assert.equal(mid.cause, inner);
  assert.equal(inner.cause, undefined);
  const e = fromNative({
    code: -1,
    message: 'outer',
    apiError: false,
    cause: {
      code: /** @type {number} */ (ownFfiId(SerializationError)),
      message: 'bad bytes',
      apiError: false,
      cause: { code: -3, message: 'not utf-8', apiError: false },
    },
  });
  assert.equal(e.constructor, KafkaError);
  const c1 = /** @type {Error} */ (e.cause);
  assert.equal(c1.constructor, SerializationError);
  assert.equal(c1.message, 'bad bytes');
  const c2 = /** @type {Error} */ (c1.cause);
  assert.equal(c2.constructor, IllegalArgumentError);
  assert.equal(c2.message, 'not utf-8');
  assert.equal(c2.cause, undefined);
});
