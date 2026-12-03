// Copyright 2025 Confluent Inc.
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

const assert = require('node:assert/strict');

const { IllegalArgumentError } = require('@confluentinc/kafka-javascript');
const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { Headers, RecordHeader } = require('@confluentinc/kafka-javascript/common/header');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

const { internalHeaders, internalRecord } = require('../../_internal');

/** @typedef {import('@confluentinc/kafka-javascript/common/header').Header} Header */

/** @param {string} s */
const bytes = (s) => Buffer.from(s, 'utf8');
/**
 * @param {string} key
 * @param {Uint8Array | null} value
 */
const H = (key, value) => new RecordHeader({ key, value });
/**
 * The headers the native send copies into the core's RecordHeaders, as
 * [key, value] pairs: each key's bytes as text, each value as it crosses.
 *
 * @param {(Uint8Array | null)[] | null} crossed
 */
const keysAsText = (crossed) => {
  if (crossed === null) return null;
  /** @type {Array<[string, Uint8Array | null]>} */
  const pairs = [];
  for (let i = 0; i < crossed.length; i += 2) {
    const key = crossed[i];
    assert.ok(key);
    pairs.push([Buffer.from(key).toString('utf8'), crossed[i + 1]]);
  }
  return pairs;
};
// ProducerRecord's constructor as its implementation takes its parameter: for
// a table of Java's forms, valid each, whose union tsc cannot pick one
// overload for (each form is typed where it is written on its own), and for
// the key sets it rejects, built at run time, which no overload names.
const AnyForm = /** @type {new (options: unknown) => ProducerRecord<unknown, unknown>} */ (/** @type {unknown} */ (ProducerRecord));
// The record as the producer sends it, through the library's own method
// (test/_internal.js).
const sending = internalRecord;

test('the fields Java leaves out default to null and no headers', () => {
  const r = new ProducerRecord({ topic: 't', value: 'v' });
  assert.equal(r.topic, 't');
  assert.equal(r.partition, null);
  assert.equal(r.timestamp, null);
  assert.equal(r.key, null);
  assert.equal(r.value, 'v');
  assert.ok(r.headers instanceof Headers);
  assert.deepEqual(r.headers.toArray(), []);
});

// A data object: Java's getters are own enumerable fields, set once in the
// constructor, so spread, JSON.stringify and structuredClone keep them.
test('the fields are own data properties, in Java order, kept by spread, JSON and structuredClone', () => {
  const headers = [new RecordHeader({ key: 'h', value: bytes('x') })];
  const r = new ProducerRecord({ topic: 't', partition: 1, timestamp: 5, key: 'k', value: 'v', headers });
  const names = ['topic', 'partition', 'timestamp', 'key', 'value', 'headers'];
  assert.deepEqual(Object.keys(r), names);
  for (const name of names) {
    const d = Object.getOwnPropertyDescriptor(r, name);
    assert.ok(d);
    assert.ok('value' in d && d.enumerable, `${name} is an own enumerable data property`);
  }
  for (const name of names) assert.equal(Object.getOwnPropertyDescriptor(ProducerRecord.prototype, name), undefined);
  // Java's long timestamp: a bigint, also when given as a number.
  const fields = { topic: 't', partition: 1, timestamp: 5n, key: 'k', value: 'v' };
  assert.deepEqual({ ...r }, { ...fields, headers: r.headers });
  // JSON writes the timestamp as a decimal string (toJSON), the headers as
  // their array (Headers' toJSON), each a {key, value} data object;
  // structuredClone keeps the fields, and the headers' own (none: Headers
  // holds its list in a private field).
  assert.deepEqual(JSON.parse(JSON.stringify(r)), {
    ...fields,
    timestamp: '5',
    headers: [{ key: 'h', value: { type: 'Buffer', data: [120] } }],
  });
  // A bigint key or value, a Java long, is a decimal string too, which
  // BigInt() reads back exactly.
  const longs = new ProducerRecord({ topic: 't', key: 2n ** 63n - 1n, value: -(2n ** 63n) });
  assert.equal(
    JSON.stringify(longs),
    '{"topic":"t","partition":null,"timestamp":null,"key":"9223372036854775807","value":"-9223372036854775808","headers":[]}',
  );
  assert.equal(BigInt(JSON.parse(JSON.stringify(longs)).value), -(2n ** 63n));
  assert.deepEqual(structuredClone(r), { ...fields, headers: {} });
  // Frozen; the headers are the record's own Headers, holding the very
  // Header objects given, as Java's new RecordHeaders(headers) does, and stay
  // writable.
  assert.equal(Object.isFrozen(r), true);
  assert.deepEqual(r.headers.toArray(), headers);
  assert.equal(r.headers.toArray()[0], headers[0]);
  // A record with no headers has its own, empty and writable, Headers.
  const empty = new ProducerRecord({ topic: 't', value: 'v' });
  assert.notEqual(empty.headers, new ProducerRecord({ topic: 'u', value: null }).headers);
  empty.headers.add({ key: 'a', value: null });
  assert.equal(empty.headers.toArray().length, 1);
});

test("headers are taken as Java's new RecordHeaders(headers) takes them: a Headers is copied, holding the same Header objects", () => {
  const a = new RecordHeader({ key: 'a', value: bytes('1') });
  const given = new Headers([a]);
  internalHeaders(given).setReadOnly();
  const r = new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: given });
  // A new Headers, writable, holding the same headers.
  assert.notEqual(r.headers, given);
  assert.equal(r.headers.toArray()[0], a);
  r.headers.add({ key: 'b', value: null });
  assert.equal(given.toArray().length, 1);
  // An iterable that is not an array, and null.
  const k = new RecordHeader({ key: 'k', value: null });
  const l = new RecordHeader({ key: 'l', value: bytes('x') });
  const set = new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: new Set([k, l]) });
  assert.deepEqual(set.headers.toArray(), [k, l]);
  assert.deepEqual(new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: null }).headers.toArray(), []);
});

test('headers may be [key, value] pairs, mixed with Header objects: each pair becomes a new RecordHeader', () => {
  const h = new RecordHeader({ key: 'h', value: null });
  const value = bytes('v');
  const r = new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: [['p', value], h, ['n', null]] });
  const [p, kept, n] = r.headers.toArray();
  assert.ok(p instanceof RecordHeader && n instanceof RecordHeader);
  assert.deepEqual([p.key(), n.key(), n.value()], ['p', 'n', null]);
  assert.equal(p.value(), value);
  assert.equal(kept, h);
  // A pair that is no [string, bytes or null]: Python's messages, naming its position.
  // @ts-expect-error a string header value: the pair check throws TypeError
  assert.throws(() => new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: [h, ['k', 'v']] }), {
    name: 'TypeError',
    message: 'headers[1] value must be a Buffer, a Uint8Array or null; got string',
  });
  // @ts-expect-error a number header key: the pair check throws TypeError
  assert.throws(() => new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: [[1, null]] }), {
    name: 'TypeError',
    message: 'headers[0] key must be a string; got number',
  });
  // @ts-expect-error a null header key: the pair check throws TypeError with Java's message
  assert.throws(() => new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: [[null, null]] }), {
    name: 'TypeError',
    message: 'Null header keys are not permitted',
  });
});

const FORMS =
  'ProducerRecord() takes one of (topic, partition, timestamp, key, value, headers), ' +
  '(topic, partition, timestamp, key, value), (topic, partition, key, value, headers), ' +
  '(topic, partition, key, value), (topic, key, value), (topic, value)';

// Java's ProducerRecordTest.testEqualsAndHashCode, with Java's Integer values
// as numbers: a ProducerRecord holds any key and value, as Java's
// ProducerRecord<K, V> does, and hashes a number as Java's Integer.
test('testEqualsAndHashCode', () => {
  const producerRecord = new ProducerRecord({ topic: 'test', partition: 1, key: 'key', value: 1 });
  assert.ok(producerRecord.equals(producerRecord));
  assert.equal(producerRecord.hashCode(), producerRecord.hashCode());

  const equalRecord = new ProducerRecord({ topic: 'test', partition: 1, key: 'key', value: 1 });
  assert.ok(producerRecord.equals(equalRecord));
  assert.equal(producerRecord.hashCode(), equalRecord.hashCode());

  const topicMisMatch = new ProducerRecord({ topic: 'test-1', partition: 1, key: 'key', value: 1 });
  assert.ok(!producerRecord.equals(topicMisMatch));

  const partitionMismatch = new ProducerRecord({ topic: 'test', partition: 2, key: 'key', value: 1 });
  assert.ok(!producerRecord.equals(partitionMismatch));

  const keyMisMatch = new ProducerRecord({ topic: 'test', partition: 1, key: 'key-1', value: 1 });
  assert.ok(!producerRecord.equals(keyMisMatch));

  const valueMisMatch = new ProducerRecord({ topic: 'test', partition: 1, key: 'key', value: 2 });
  assert.ok(!producerRecord.equals(valueMisMatch));

  const nullFieldsRecord = new ProducerRecord({ topic: 'topic', partition: null, timestamp: null, key: null, value: null, headers: null });
  assert.ok(nullFieldsRecord.equals(nullFieldsRecord));
  assert.equal(nullFieldsRecord.hashCode(), nullFieldsRecord.hashCode());
});

// The hash codes Java's own ProducerRecord.hashCode() gives (kafka-clients,
// run on the same records), and equals' other cases.
test("hashCode is Java's, and equals compares as Java's does", () => {
  const headers = new Headers([H('k', Buffer.from([1, -1, 127, -128])), H('\u{1F600}\u00e9', null)]);
  const r1 = new ProducerRecord({ topic: 'orders', partition: 3, timestamp: 1700000000000n, key: 'key-\u00e9', value: 'value', headers });
  assert.equal(r1.hashCode(), 238870061);
  assert.equal(new ProducerRecord({ topic: 't', value: null }).hashCode(), -973955989);
  assert.equal(new ProducerRecord({ topic: 't', partition: null, timestamp: 4294967296n, key: null, value: 'v' }).hashCode(), -973952330);
  assert.equal(
    new ProducerRecord({ topic: 't', partition: 0, timestamp: 9223372036854775807n, key: 'k', value: null }).hashCode(),
    1173630486,
  );
  // A timestamp given as a number is the same Long.
  assert.equal(new ProducerRecord({ topic: 't', partition: null, timestamp: 4294967296, key: null, value: 'v' }).hashCode(), -973952330);
  // Equal headers make equal records; other headers do not.
  const same = new ProducerRecord({
    topic: 'orders',
    partition: 3,
    timestamp: 1700000000000n,
    key: 'key-\u00e9',
    value: 'value',
    headers: new Headers(headers),
  });
  assert.ok(r1.equals(same));
  assert.ok(r1.equals({ o: same }));
  assert.equal(r1.hashCode(), same.hashCode());
  const other = new ProducerRecord({
    topic: 'orders',
    partition: 3,
    timestamp: 1700000000000n,
    key: 'key-\u00e9',
    value: 'value',
    headers: [],
  });
  assert.ok(!r1.equals(other));
  // A byte key or value is Java's byte[]: equal only to itself.
  const key = bytes('k');
  assert.ok(new ProducerRecord({ topic: 't', key, value: null }).equals(new ProducerRecord({ topic: 't', key, value: null })));
  assert.ok(!new ProducerRecord({ topic: 't', key, value: null }).equals(new ProducerRecord({ topic: 't', key: bytes('k'), value: null })));
  // Its hash code stays the same when its bytes change or it is transferred, as Java's byte[] identity hash does.
  const record = new ProducerRecord({ topic: 't', key, value: null });
  const before = record.hashCode();
  key[0] = 0x78;
  assert.equal(record.hashCode(), before);
  const value = new Uint8Array([1, 2, 3]);
  const withValue = new ProducerRecord({ topic: 't', key: null, value });
  const hash = withValue.hashCode();
  // ArrayBuffer.prototype.transfer is ES2024, past the type check's lib.
  /** @type {ArrayBuffer & { transfer(): ArrayBuffer }} */ (value.buffer).transfer();
  assert.equal(withValue.hashCode(), hash);
  assert.ok(withValue.equals(withValue));
  // Anything else is not equal.
  for (const o of [null, 'orders', 1, r1.toJSON()]) assert.equal(r1.equals({ o }), false);
  assert.ok(!r1.equals(headers));
  // The form checks.
  assert.throws(() => r1.equals({}), { name: 'IllegalArgumentError', message: 'equals() takes one of (o); got ()' });
  // @ts-expect-error an argument to a reader: the form check throws TypeError
  assert.throws(() => r1.hashCode(1), { name: 'TypeError', message: 'hashCode() only reads: it takes no argument' });
});

// Java's ProducerRecordTest.testInvalidRecords, with Java's messages.
test("Java's constructor checks keep Java's messages", () => {
  assert.throws(
    // @ts-expect-error a null topic: Java's null check throws IllegalArgumentError
    () => new ProducerRecord({ topic: null, partition: 0, key: 'key', value: 'v' }),
    (e) => {
      assert.ok(e instanceof IllegalArgumentError);
      assert.ok(!(e instanceof KafkaError));
      assert.equal(e.name, 'IllegalArgumentError');
      assert.ok(e instanceof RangeError);
      assert.equal(e.message, 'Topic cannot be null.');
      return true;
    },
  );
  // An undefined topic is refused: leave the key out, or pass null.
  // @ts-expect-error an undefined topic: the undefined check throws TypeError
  assert.throws(() => new ProducerRecord({ topic: undefined, partition: 0, key: 'key', value: 'v' }), {
    name: 'TypeError',
    message: "topic must not be undefined. Leave the key out, or pass null for Java's null",
  });
  // A topic left out matches no Java constructor.
  // @ts-expect-error a missing topic: the form check throws IllegalArgumentError
  assert.throws(() => new ProducerRecord({ partition: 0, key: 'key', value: 'v' }), {
    name: 'IllegalArgumentError',
    message: `${FORMS}; got (partition, key, value)`,
  });
  assert.throws(() => new ProducerRecord({ topic: 'test', partition: 0, timestamp: -1, key: 'key', value: 'v' }), {
    name: 'IllegalArgumentError',
    message: 'Invalid timestamp: -1. Timestamp should always be non-negative or null.',
  });
  assert.throws(() => new ProducerRecord({ topic: 'test', partition: -1, key: 'key', value: 'v' }), {
    name: 'IllegalArgumentError',
    message: 'Invalid partition: -1. Partition number should always be non-negative or null.',
  });
  assert.throws(
    () =>
      new ProducerRecord({
        topic: 't',
        partition: null,
        key: null,
        value: 'v',
        // @ts-expect-error a null header key: the header's null check throws TypeError
        headers: [new RecordHeader({ key: null, value: bytes('x') })],
      }),
    {
      name: 'TypeError',
      message: 'Null header keys are not permitted',
    },
  );
  // A null header: Java's RecordHeaders requireNonNull(header, "Header cannot be null.").
  // @ts-expect-error a null header: the headers' null check throws TypeError
  assert.throws(() => new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: [null] }), {
    name: 'TypeError',
    message: 'Header cannot be null.',
  });
});

test("Java's six constructors each build the record they name", () => {
  const h = [new RecordHeader({ key: 'h', value: bytes('x') })];
  const cases = /** @type {const} */ ([
    [{ topic: 't', partition: 1, timestamp: 2, key: 'k', value: 'v', headers: h }, [1, 2n, 'k', 'v', 1]],
    [{ topic: 't', partition: 1, timestamp: 2n, key: 'k', value: 'v' }, [1, 2n, 'k', 'v', 0]],
    [{ topic: 't', partition: 1, key: 'k', value: 'v', headers: h }, [1, null, 'k', 'v', 1]],
    [{ topic: 't', partition: 1, key: 'k', value: 'v' }, [1, null, 'k', 'v', 0]],
    [{ topic: 't', key: 'k', value: 'v' }, [null, null, 'k', 'v', 0]],
    [{ topic: 't', value: 'v' }, [null, null, null, 'v', 0]],
    // null is Java's null, given: it selects the constructor taking it.
    [{ topic: 't', partition: null, timestamp: null, key: null, value: null, headers: null }, [null, null, null, null, 0]],
  ]);
  for (const [options, [partition, timestamp, key, value, headers]] of cases) {
    // A row of the union of the six forms, valid each, for which tsc picks no
    // single overload: the call goes through the implementation's parameter.
    const r = new AnyForm(options);
    assert.equal(r.topic, 't');
    assert.equal(r.partition, partition);
    assert.equal(r.timestamp, timestamp);
    assert.equal(r.key, key);
    assert.equal(r.value, value);
    assert.equal(r.headers.toArray().length, headers);
  }
});

test("a parameter given as undefined is a TypeError; value's message says null sends a tombstone", () => {
  assert.throws(() => new ProducerRecord({ topic: 't', value: undefined }), {
    name: 'TypeError',
    message: "value must not be undefined. Pass null for Java's null, which sends a tombstone.",
  });
  for (const name of ['partition', 'timestamp', 'key', 'headers']) {
    const options = { topic: 't', partition: null, timestamp: null, key: null, value: 'v', headers: null, [name]: undefined };
    assert.throws(() => new ProducerRecord(options), {
      name: 'TypeError',
      message: `${name} must not be undefined. Leave the key out, or pass null for Java's null`,
    });
  }
});

test("undefined inside the headers is a TypeError; a null header value is Java's null", () => {
  /** @param {Iterable<Header | readonly [string, Uint8Array | null]> | null} headers */
  const record = (headers) => new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers });
  const [header] = record([new RecordHeader({ key: 'h', value: null })]).headers.toArray();
  assert.deepEqual([header.key(), header.value()], ['h', null]);
  // @ts-expect-error an undefined header: the undefined check throws TypeError
  assert.throws(() => record([undefined]), {
    name: 'TypeError',
    message: 'headers[0] must not be undefined. Pass a Header or a [key, value] pair, or leave it out',
  });
  // @ts-expect-error an undefined header value: the undefined check throws TypeError
  assert.throws(() => new RecordHeader({ key: 'h', value: undefined }), {
    name: 'TypeError',
    message: "value must not be undefined. Pass null for Java's null",
  });
  // @ts-expect-error an undefined pair value: the undefined check throws TypeError
  assert.throws(() => record([['h', undefined]]), {
    name: 'TypeError',
    message: "headers[0] value must not be undefined. Pass null for Java's null",
  });
});

test('a call with no argument, undefined or more than one argument is refused', () => {
  // @ts-expect-error undefined for the options: the undefined check throws TypeError
  assert.throws(() => new ProducerRecord(undefined), {
    name: 'TypeError',
    message: "ProducerRecord() takes one object of named parameters, not undefined: leave the argument out, or pass null for Java's null",
  });
  // @ts-expect-error a second argument: the form check throws IllegalArgumentError
  assert.throws(() => new ProducerRecord({ topic: 't', value: 'v' }, 'extra'), {
    name: 'IllegalArgumentError',
    message: `${FORMS}; got 2 arguments, not one object of named parameters`,
  });
});

test('the constructor reads only the parameters the form check saw: own enumerable keys', () => {
  // An object whose prototype holds parameters is no options object.
  const inherited = Object.assign(Object.create({ partition: 3, key: 'k', timestamp: 7, headers: null }), {
    topic: 't',
    value: 'v',
  });
  assert.throws(() => new ProducerRecord(inherited), {
    name: 'IllegalArgumentError',
    message: `${FORMS}; got an object`,
  });
  // A non-enumerable own partition is not given.
  const hidden = { topic: 't', value: 'v' };
  Object.defineProperty(hidden, 'partition', { value: 3, enumerable: false });
  assert.equal(new ProducerRecord(hidden).partition, null);
  // Nor is a partition on a polluted Object.prototype.
  /** @type {Record<string, unknown>} */ (Object.prototype).partition = 0;
  try {
    assert.equal(new ProducerRecord({ topic: 't', value: 'v' }).partition, null);
  } finally {
    delete (/** @type {Record<string, unknown>} */ (Object.prototype).partition);
  }
});

test('every set of parameters that is not a Java constructor is an IllegalArgumentError', () => {
  const names = ['topic', 'partition', 'timestamp', 'key', 'value', 'headers'];
  /** @type {Record<string, unknown>} */
  const values = { topic: 't', partition: 0, timestamp: 0, key: 'k', value: 'v', headers: [] };
  const java = new Set([
    'topic,partition,timestamp,key,value,headers',
    'topic,partition,timestamp,key,value',
    'topic,partition,key,value,headers',
    'topic,partition,key,value',
    'topic,key,value',
    'topic,value',
  ]);
  let rejected = 0;
  for (let mask = 0; mask < 1 << names.length; mask++) {
    const given = names.filter((n, i) => mask & (1 << i));
    const options = Object.fromEntries(given.map((n) => [n, values[n]]));
    if (java.has(given.join(','))) {
      // An options object built at run time, one of Java's forms, whose keys
      // tsc cannot see: the call goes through the implementation's parameter.
      assert.ok(new AnyForm(options) instanceof ProducerRecord, given.join(', '));
      continue;
    }
    rejected += 1;
    assert.throws(
      () => new AnyForm(options),
      (e) => {
        assert.ok(e instanceof IllegalArgumentError);
        assert.equal(e.message, `${FORMS}; got (${given.join(', ')})`);
        return true;
      },
    );
  }
  assert.equal(rejected, 64 - 6);
  // A name no constructor has.
  // @ts-expect-error an unknown key: the form check throws IllegalArgumentError
  assert.throws(() => new ProducerRecord({ topic: 't', value: 'v', offset: 0 }), {
    name: 'IllegalArgumentError',
    message: `${FORMS}; got (topic, value, offset)`,
  });
});

test('values of the wrong type are TypeErrors', () => {
  // @ts-expect-error no argument: the form check throws IllegalArgumentError
  assert.throws(() => new ProducerRecord(), { name: 'IllegalArgumentError', message: `${FORMS}; got ()` });
  // @ts-expect-error a string for the options: the form check throws IllegalArgumentError
  assert.throws(() => new ProducerRecord('t'), {
    name: 'IllegalArgumentError',
    message: `${FORMS}; got a string`,
  });
  // @ts-expect-error a number for the topic: the type check throws TypeError
  assert.throws(() => new ProducerRecord({ topic: 1, value: 'v' }), { name: 'TypeError', message: 'topic must be a string' });
  // A key and a value are what the producer's serializers take, as Java's
  // ProducerRecord<K, V> holds any K and V: without a serializer, send()
  // refuses one that is not bytes or a string.
  const order = { id: 1 };
  const typed = new ProducerRecord({ topic: 't', key: 1, value: order });
  assert.equal(typed.key, 1);
  assert.equal(typed.value, order);
  assert.throws(() => sending(typed).internalToNative(), {
    name: 'TypeError',
    message: 'key must be a Buffer, a Uint8Array or null when the producer has no key serializer',
  });
  assert.throws(() => sending(new ProducerRecord({ topic: 't', value: {} })).internalToNative(), {
    name: 'TypeError',
    message: 'value must be a Buffer, a Uint8Array or null when the producer has no value serializer',
  });
  assert.throws(() => new ProducerRecord({ topic: 't', partition: 1.5, key: null, value: 'v' }), {
    name: 'TypeError',
    message: 'partition must be an integer or null',
  });
  // Java's int range: a RangeError beyond it, Java's own check below zero.
  for (const partition of [2 ** 31, -(2 ** 31) - 1]) {
    assert.throws(() => new ProducerRecord({ topic: 't', partition, key: null, value: 'v' }), {
      name: 'RangeError',
      message: 'partition must be from -2147483648 to 2147483647',
    });
  }
  // Java's long: a number above 2^53 - 1 throws rather than rounding, and a
  // bigint holds every long exactly.
  assert.throws(() => new ProducerRecord({ topic: 't', partition: null, timestamp: 2 ** 53, key: null, value: 'v' }), {
    name: 'RangeError',
    message: 'timestamp must be a bigint beyond 2^53 - 1: a number holds no larger integer exactly',
  });
  assert.equal(
    new ProducerRecord({ topic: 't', partition: null, timestamp: 2n ** 63n - 1n, key: null, value: 'v' }).timestamp,
    2n ** 63n - 1n,
  );
  assert.equal(
    new ProducerRecord({ topic: 't', partition: null, timestamp: Number.MAX_SAFE_INTEGER, key: null, value: 'v' }).timestamp,
    9007199254740991n,
  );
  assert.throws(() => new ProducerRecord({ topic: 't', partition: null, timestamp: 2n ** 63n, key: null, value: 'v' }), {
    name: 'RangeError',
    message: 'timestamp must be from -9223372036854775808 to 9223372036854775807',
  });
  assert.throws(() => new ProducerRecord({ topic: 't', partition: null, timestamp: 1.5, key: null, value: 'v' }), {
    name: 'TypeError',
    message: 'timestamp must be a bigint, an integer or null',
  });
  // @ts-expect-error a string for the headers: the type check throws TypeError
  assert.throws(() => new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: 'x' }), {
    name: 'TypeError',
    message: 'headers must be a Headers, or an iterable of Header objects and [key, value] pairs',
  });
  // A {key, value} object is not a Header: its key and value are no methods.
  // @ts-expect-error a plain object for a Header: the header check throws TypeError
  assert.throws(() => new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: [{ key: 'h', value: null }] }), {
    name: 'TypeError',
    message: 'headers[0] must be a Header or a [key, value] pair; got Object',
  });
});

test("the caller's key and value bytes cross as they are, for the addon to borrow", () => {
  const key = Buffer.from('k');
  const value = new Uint8Array([1, 2, 3]);
  const r = new ProducerRecord({ topic: 't', partition: 3, timestamp: 1000, key, value });
  const [topic, partition, timestamp, k, v, headers] = sending(r).internalToNative();
  assert.equal(topic, 't');
  assert.equal(partition, 3);
  assert.equal(timestamp, 1000n);
  assert.equal(k, key);
  assert.equal(v, value);
  assert.equal(headers, null);
});

test('a string key or value points to StringSerializer; null stays null', () => {
  const r = new ProducerRecord({
    topic: 't',
    partition: null,
    key: null,
    value: null,
    headers: [H('h', bytes('é')), H('n', null)],
  });
  const [, partition, timestamp, k, v, headers] = sending(r).internalToNative();
  assert.equal(partition, -1);
  assert.equal(timestamp, -1n);
  assert.equal(k, null);
  assert.equal(v, null);
  assert.deepEqual(keysAsText(headers), [
    ['h', bytes('é')],
    ['n', null],
  ]);
  // A string can't reach the FFI as bytes without a serializer (JS
  // conventions, Types and Class family); the headers stay writable.
  const s = new ProducerRecord({ topic: 't', key: 'clé', value: null });
  assert.throws(() => sending(s).internalToNative(), {
    name: 'TypeError',
    message:
      "key is a string, and the producer has no key serializer: give the producer keySerializer: new StringSerializer() (or 'key.serializer': " +
      '() => new StringSerializer() in its configuration), from @confluentinc/kafka-javascript/common/serialization, or send a Buffer or a Uint8Array',
  });
  s.headers.add({ key: 'still', value: null });
  // Bytes a serializer returned are what crosses.
  assert.deepEqual(sending(s).internalToNative(Buffer.from('k'), null).slice(3, 5), [Buffer.from('k'), null]);
});

test("send seals the headers once the fields are checked, as Java's doSend calls setReadOnly", () => {
  const r = new ProducerRecord({ topic: 't', partition: null, key: null, value: Buffer.from('v'), headers: [H('a', null)] });
  r.headers.add({ key: 'b', value: null });
  sending(r).internalToNative();
  const closed = { name: 'IllegalStateError', message: 'RecordHeaders has been closed.' };
  assert.throws(() => r.headers.add({ key: 'c', value: null }), closed);
  assert.throws(() => r.headers.remove('a'), closed);
  assert.match(String(r), /isReadOnly = true/);
  // Reading is unaffected, and so is a second send of the same record.
  const b = r.headers.lastHeader('b');
  assert.ok(b);
  assert.equal(b.key(), 'b');
  assert.deepEqual(keysAsText(sending(r).internalToNative()[5]), [
    ['a', null],
    ['b', null],
  ]);
});

// The record is frozen: plain JavaScript cannot reassign a field after the
// constructor checked it, so send() checks nothing again (JS conventions,
// Errors: the binding repeats no precondition).
test('the record is frozen: a field cannot be reassigned, so send reads what the constructor checked', () => {
  const r = new ProducerRecord({
    topic: 't',
    partition: 0,
    timestamp: 1,
    key: Buffer.from('k'),
    value: Buffer.from('v'),
    headers: [H('h', bytes('x'))],
  });
  assert.equal(Object.isFrozen(r), true);
  for (const [field, value] of /** @type {const} */ ([
    ['value', undefined],
    ['key', 42],
    ['partition', -5],
    ['timestamp', NaN],
    ['topic', null],
    ['headers', null],
  ])) {
    // Test files are strict mode: the assignment throws.
    assert.throws(
      () => {
        // @ts-expect-error a write to a field of a frozen record: strict mode throws TypeError
        r[field] = value;
      },
      TypeError,
      field,
    );
  }
  assert.throws(() => {
    // @ts-expect-error a new field on a frozen record: strict mode throws TypeError
    r.extra = 1;
  }, TypeError);
  const [topic, partition, timestamp, key, value, headers] = sending(r).internalToNative();
  assert.ok(key);
  assert.ok(value);
  assert.deepEqual([topic, partition, timestamp, Buffer.from(key).toString(), Buffer.from(value).toString()], ['t', 0, 1n, 'k', 'v']);
  assert.deepEqual(keysAsText(headers), [['h', bytes('x')]]);
  // The headers are read-only once converted, as Java's doSend seals them.
  assert.equal(internalHeaders(r.headers).isReadOnly(), true);
  // A record with no headers sends none.
  const none = new ProducerRecord({ topic: 't', partition: null, key: null, value: Buffer.from('v') });
  assert.equal(sending(none).internalToNative()[5], null);
});

test('toString follows Java', () => {
  const r = new ProducerRecord({ topic: 't', partition: null, key: 'k', value: Buffer.from([1, 255]), headers: [H('h', null)] });
  assert.equal(
    r.toString(),
    'ProducerRecord(topic=t, partition=null, headers=RecordHeaders(headers = [RecordHeader(key = h, value = null)], ' +
      'isReadOnly = false), key=k, value=[1, -1], timestamp=null)',
  );
  // A header value is bytes, printed as Arrays.toString(value()) does; a
  // string key or value prints as text.
  const s = new ProducerRecord({
    topic: 't',
    partition: 2,
    timestamp: 5,
    key: 'k',
    value: 'v',
    headers: [H('a', bytes('vé')), ['b', new Uint8Array([118])]],
  });
  assert.equal(
    s.toString(),
    'ProducerRecord(topic=t, partition=2, headers=RecordHeaders(headers = [RecordHeader(key = a, value = [118, -61, -87]), ' +
      'RecordHeader(key = b, value = [118])], isReadOnly = false), key=k, value=v, timestamp=5)',
  );
});

// toString() and hashCode() as Java's kafka-clients computes them, read from
// test/java_vectors.json (tools/java-vectors/JavaVectors.java).
test("toString() and hashCode() match Java's for records, record metadata and headers, as Kafka's kafka-clients wrote them", () => {
  const { TopicPartition } = require('@confluentinc/kafka-javascript/common');
  const { RecordMetadata } = require('@confluentinc/kafka-javascript/producer');
  /** @type {{ objects: Array<{ what: string, toString: string, hashCode?: number }> }} */
  const vectors = require('../../java_vectors.json');
  const headers = () => new Headers([new RecordHeader({ key: 'h', value: Buffer.from('v') }), ['n', null]]);
  /** @type {Record<string, () => { toString(): string, hashCode?: () => number }>} */
  const made = {
    'ProducerRecord(t, v)': () => new ProducerRecord({ topic: 't', value: 'v' }),
    'ProducerRecord(t, 3, 42, k, v, headers)': () =>
      new ProducerRecord({ topic: 't', partition: 3, timestamp: 42, key: 'k', value: 'v', headers: headers() }),
    'ProducerRecord(t, null, null, null, null)': () =>
      new ProducerRecord({ topic: 't', partition: null, timestamp: null, key: null, value: null }),
    'RecordMetadata(t-1, 5, 7, 1000, 2, 3)': () =>
      new RecordMetadata({
        topicPartition: new TopicPartition({ topic: 't', partition: 1 }),
        baseOffset: 5,
        batchIndex: 7,
        timestamp: 1000,
        serializedKeySize: 2,
        serializedValueSize: 3,
      }),
    'RecordMetadata(t-0, -1, 0, -1, -1, -1)': () =>
      new RecordMetadata({
        topicPartition: new TopicPartition({ topic: 't', partition: 0 }),
        baseOffset: -1,
        batchIndex: 0,
        timestamp: -1,
        serializedKeySize: -1,
        serializedValueSize: -1,
      }),
    'RecordHeader(h, v)': () => new RecordHeader({ key: 'h', value: Buffer.from('v') }),
    'RecordHeader(n, null)': () => new RecordHeader({ key: 'n', value: null }),
    'RecordHeaders(h=v, n=null)': headers,
  };
  assert.deepEqual(vectors.objects.map((v) => v.what).sort(), Object.keys(made).sort());
  for (const v of vectors.objects) {
    const object = made[v.what]();
    assert.equal(object.toString(), v.toString, v.what);
    if (v.hashCode !== undefined) assert.equal(/** @type {() => number} */ (object.hashCode).call(object), v.hashCode, v.what);
  }
});
