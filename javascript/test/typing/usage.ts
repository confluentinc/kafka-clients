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

// The typing test: compiled by test/typing/typing.test.js with
// `tsc --noEmit --strict` against the declarations tsc compiles into dist/,
// resolved through package.json's `exports` (the package's own name). Every
// `@ts-expect-error` line must be a type error, and the types the client
// returns are asserted with expect-type's `expectTypeOf`: `toEqualTypeOf`
// for an exact type, `toExtend` where a value is one of a wider type (an
// error of its parent class, a value of the caller's own type).

import { expectTypeOf } from 'expect-type';
import type { Duration } from '@confluentinc/kafka-javascript';
// @ts-expect-error the root exports no namespace: each package has its own import path
import { producer } from '@confluentinc/kafka-javascript';
import {
  type Callback,
  type CloseArgs,
  KafkaProducer,
  MockProducer,
  type Partitioner,
  type Producer,
  ProducerConfig,
  type ProducerConfigs,
  ProducerRecord,
  RecordMetadata,
} from '@confluentinc/kafka-javascript/producer';
import {
  KafkaError,
  KafkaFuture,
  type Metric,
  MetricName,
  MetricNameMap,
  Node,
  PartitionInfo,
  TopicPartition,
  TopicPartitionMap,
  TopicPartitionSet,
} from '@confluentinc/kafka-javascript/common';
import { KafkaMetric } from '@confluentinc/kafka-javascript/common/metrics';
import { CancellationError, ExecutionError, IllegalArgumentError, IllegalStateError } from '@confluentinc/kafka-javascript';
import {
  AuthenticationError,
  GroupAuthorizationError,
  RecordDeserializationError,
  RecordTooLargeError,
  RetriableError,
  SaslAuthenticationError,
  ThrottlingQuotaExceededError,
  TopicAuthorizationError,
} from '@confluentinc/kafka-javascript/common/errors';
import {
  CloseOptions,
  ConsumerConfig,
  type ConsumerConfigs,
  ConsumerGroupMetadata,
  type ConsumerRebalanceListener,
  ConsumerRecord,
  ConsumerRecords,
  type Consumer,
  GroupProtocol,
  KafkaConsumer,
  LogTruncationError,
  MockConsumer,
  NoOffsetForPartitionError,
  OffsetAndMetadata,
  OffsetAndTimestamp,
  type OffsetCommitCallback,
  OffsetOutOfRangeError,
  SubscriptionPattern,
} from '@confluentinc/kafka-javascript/consumer';
import { TimestampType } from '@confluentinc/kafka-javascript/common/record';
import { QuotaViolationError } from '@confluentinc/kafka-javascript/common/metrics';
import { ConfigError, SaslConfigs, SslClientAuth, SslConfigs } from '@confluentinc/kafka-javascript/common/config';
import { SecurityProtocol } from '@confluentinc/kafka-javascript/common/security/auth';
import { type Header, Headers, RecordHeader } from '@confluentinc/kafka-javascript/common/header';
import {
  type Deserializer,
  IntegerDeserializer,
  LongDeserializer,
  LongSerializer,
  type Serializer,
  StringDeserializer,
  StringSerializer,
  UUIDSerializer,
  VoidDeserializer,
  VoidSerializer,
} from '@confluentinc/kafka-javascript/common/serialization';

void producer;

const configs: ProducerConfigs = {
  'bootstrap.servers': 'localhost:9092',
  'linger.ms': 5,
  'enable.idempotence': true,
  'buffer.memory': 33554432n,
  'bootstrap.servers.list': ['a:1', 'b:2'],
  'client.id': null,
};
// @ts-expect-error a configuration is a plain object, not a Map
const fromMap: ProducerConfigs = new Map<string, unknown>([['bootstrap.servers', 'localhost:9092']]);
void fromMap;
// The serde config keys take a synchronous function ({ configs, isKey }) => serializer.
const viaConfig: ProducerConfigs = {
  'bootstrap.servers': 'localhost:9092',
  'key.serializer': ({ configs: given, isKey }) => {
    expectTypeOf(given).toEqualTypeOf<Readonly<Record<string, unknown>>>();
    expectTypeOf(isKey).toEqualTypeOf<boolean>();
    return { serialize: () => null };
  },
  'value.serializer': null,
};
void viaConfig;
// @ts-expect-error a class name cannot be loaded in JavaScript
const byClassName: ProducerConfigs = { 'key.serializer': 'org.apache.kafka.common.serialization.StringSerializer' };
void byClassName;
// A function returning a Promise of the serializer is typed for the
// constructor and create() alike (one config type); only create() waits for
// it, and the constructor refuses it at run time.
const asyncFactory: ProducerConfigs = { 'value.serializer': async () => ({ serialize: () => null }) };
expectTypeOf(KafkaProducer.create(asyncFactory)).toEqualTypeOf<Promise<KafkaProducer<Uint8Array, Uint8Array>>>();
expectTypeOf(KafkaProducer.create({ configs: asyncFactory })).toEqualTypeOf<Promise<KafkaProducer<Uint8Array, Uint8Array>>>();
const refusedAtRunTime = (): KafkaProducer => new KafkaProducer(asyncFactory);
void refusedAtRunTime;
// @ts-expect-error a known key that is no serde key takes no function
const lingerFunction: ProducerConfigs = { 'linger.ms': () => ({ serialize: () => null }) };
void lingerFunction;

const headers: Header[] = [new RecordHeader({ key: 'h', value: Buffer.from('v') }), new RecordHeader({ key: 'n', value: null })];
// A producer without serializers is a KafkaProducer<Uint8Array, Uint8Array>:
// its records hold bytes.
const key = Buffer.from('k');
const record = new ProducerRecord({ topic: 't', partition: 0, timestamp: null, key, value: new Uint8Array(1), headers });
expectTypeOf(record).toExtend<ProducerRecord<Uint8Array, Uint8Array>>();
// One signature per Java constructor.
new ProducerRecord({ topic: 't', partition: 0, timestamp: 5, key: null, value: 'v' });
// A long takes a bigint too.
new ProducerRecord({ topic: 't', partition: 0, timestamp: 5n, key: null, value: 'v' });
new ProducerRecord({ topic: 't', partition: null, key, value: 'v', headers });
new ProducerRecord({ topic: 't', partition: null, key: null, value: null });
new ProducerRecord({ topic: 't', key, value: 'v' });
new ProducerRecord({ topic: 't', value: null });
const topic = record.topic;
expectTypeOf(topic).toEqualTypeOf<string>();
const partition = record.partition;
expectTypeOf(partition).toEqualTypeOf<number | null>();
const recordHeaders = record.headers;
expectTypeOf(recordHeaders).toEqualTypeOf<Headers>();
void [topic, partition, recordHeaders];
// toJSON() writes a bigint key or value, a Java long, as a decimal string,
// and keeps any other.
const longProducerRecord = new ProducerRecord({ topic: 't', key: 1n, value: 'v' });
expectTypeOf(longProducerRecord.toJSON().key).toEqualTypeOf<string | null>();
expectTypeOf(longProducerRecord.toJSON().value).toEqualTypeOf<string | null>();
expectTypeOf(record.toJSON().key).toEqualTypeOf<typeof key | null>();
// Headers: Java's members, the headers given in any of the three forms.
const built = new Headers([new RecordHeader({ key: 'a', value: Buffer.from('1') })])
  .add(new RecordHeader({ key: 'b', value: null }))
  .add({ key: 'c', value: null });
expectTypeOf(built).toEqualTypeOf<Headers>();
new Headers({ headers: built });
new Headers({ headers: null });
new Headers();
new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: built });
// Where Java takes headers, a [key, value] pair is a header too, mixed with
// Header objects, a value bytes or null; a frozen pair included.
new Headers([['k', null], new RecordHeader({ key: 'h', value: null }), ['v', Buffer.from('1')], ['u', new Uint8Array(1)]]);
new Headers({ headers: [['k', null]] as const });
new ProducerRecord({
  topic: 't',
  partition: null,
  key: null,
  value: 'v',
  headers: [
    ['k', Buffer.from('1')],
    ['n', null],
  ],
});
new ProducerRecord({ topic: 't', partition: null, key: null, value: 'v', headers: new Set([['k', null] as const]) });
// A Header the app implements is a Header, given by name to add(): a plain
// object given bare is the { key, value } options object.
const ownHeader: Header = { key: () => 'own', value: () => null };
new Headers([ownHeader]).add({ header: ownHeader });
new Headers().add({ header: { key: () => 'literal', value: () => null } });
// Given bare, only a RecordHeader: TypeScript cannot tell another Header from
// a plain object, which the run time reads as the options object.
new Headers().add(new RecordHeader({ key: 'r', value: null }));
// @ts-expect-error a plain object given bare is the { key, value } options object
new Headers().add({ key: () => 'literal', value: () => null });
// @ts-expect-error a Header of another class goes by name, add({ header })
new Headers().add(ownHeader);
const last = built.lastHeader('a');
expectTypeOf(last).toEqualTypeOf<Header | null>();
const byKey = built.headers({ key: 'a' });
expectTypeOf(byKey).toEqualTypeOf<Iterable<Header>>();
const asArray = built.toArray();
expectTypeOf(asArray).toEqualTypeOf<Header[]>();
// Header keeps Java's methods; a value is returned as a Buffer.
const headerValue = asArray[0].value();
expectTypeOf(headerValue).toEqualTypeOf<Buffer | null>();
const headerKey = asArray[0].key();
expectTypeOf(headerKey).toEqualTypeOf<string>();
for (const h of built.remove('a')) void h.key();
// equals and hashCode stay methods (Java's), on the records and the headers.
expectTypeOf(record.equals(record)).toEqualTypeOf<boolean>();
expectTypeOf(record.equals({ o: null })).toEqualTypeOf<boolean>();
expectTypeOf(record.hashCode()).toEqualTypeOf<number>();
const recordHeader = new RecordHeader({ key: 'h', value: null });
expectTypeOf(recordHeader.equals(recordHeader)).toEqualTypeOf<boolean>();
expectTypeOf(recordHeader.hashCode()).toEqualTypeOf<number>();
expectTypeOf(recordHeader.value()).toEqualTypeOf<Buffer | null>();
expectTypeOf(recordHeader).toExtend<Header>();
expectTypeOf(built.hashCode()).toEqualTypeOf<number>();
// @ts-expect-error hashCode() only reads: it takes no argument
built.hashCode(1);
// @ts-expect-error key() only reads: it takes no argument
asArray[0].key(1);
// @ts-expect-error a Header's key is a method, not a field
const notAKeyField: string = asArray[0].key;
void notAKeyField;
void [last, byKey, headerValue, headerKey];
// @ts-expect-error a header value is bytes: encode a string first
new RecordHeader({ key: 'k', value: 'v' });
// @ts-expect-error a header key is a string
new RecordHeader({ key: 1, value: null });
// @ts-expect-error Header is an interface: RecordHeader builds a header
new Header({ key: 'k', value: null });
// @ts-expect-error a pair's value is bytes or null: encode a string first
new Headers([['k', 'v']]);
// @ts-expect-error a pair's key is a string
new Headers([[1, null]]);
// @ts-expect-error a pair has two elements
new Headers([['k', null, 'extra']]);
// @ts-expect-error add takes one Header, or the key and value by name, not a pair
built.add(['k', null]);
// @ts-expect-error a {key, value} object is not a Header
built.add({ header: { key: 'k', value: null } });
// A data object: its fields spread into a plain object of the same types.
const {
  timestamp: recordTimestamp,
  key: recordKey,
  value: recordValue,
}: { timestamp: bigint | null; key: Buffer | null; value: Uint8Array | null } = { ...record };
void [recordTimestamp, recordKey, recordValue];

const callback: Callback = ({ metadata, exception: error }: { metadata: RecordMetadata; exception: Error | null }) => {
  // Java's long: a bigint.
  const offset = metadata.offset;
  expectTypeOf(offset).toEqualTypeOf<bigint>();
  expectTypeOf(metadata.timestamp).toEqualTypeOf<bigint>();
  expectTypeOf(metadata.partition).toEqualTypeOf<number>();
  const hasOffset = metadata.hasOffset;
  expectTypeOf(hasOffset).toEqualTypeOf<boolean>();
  // Classified with instanceof (or `name`): an error has no code or retriable flag.
  if (error instanceof KafkaError) {
    const name = error.name;
    expectTypeOf(name).toEqualTypeOf<string>();
    const message = error.message;
    expectTypeOf(message).toEqualTypeOf<string>();
    const cause = error.cause;
    expectTypeOf(cause).toEqualTypeOf<unknown>();
    void [name, message, cause];
    // @ts-expect-error the FFI id is private
    void error.code;
    // @ts-expect-error retriable is instanceof RetriableError
    void error.retriable;
    // @ts-expect-error the enumerator name is private too
    void error.errorName;
    // @ts-expect-error apiError is instanceof ApiError
    void error.apiError;
  }
  void [offset, hasOffset];
};

async function produce(): Promise<void> {
  const kafkaProducer = new KafkaProducer({ configs });
  // The configs on their own, Java's one-parameter constructor.
  const bareProducer = new KafkaProducer(configs);
  // Java's Producer interface, which KafkaProducer implements.
  const asInterface: Producer = kafkaProducer;
  expectTypeOf(asInterface.send).returns.toEqualTypeOf<Promise<KafkaFuture<RecordMetadata>>>();
  expectTypeOf(asInterface.flush).returns.toEqualTypeOf<Promise<void>>();
  // @ts-expect-error KafkaFuture is abstract, as Java's is
  void new KafkaFuture<number>();
  // KafkaFuture is checked by name, not by shape: an object with its
  // methods is no KafkaFuture.
  const real = KafkaFuture.completedFuture(1);
  const lookAlike = {
    toCompletionStage: () => real.toCompletionStage(),
    thenApply: real.thenApply.bind(real),
    whenComplete: real.whenComplete.bind(real),
    cancel: real.cancel.bind(real),
    get: real.get.bind(real),
    getNow: real.getNow.bind(real),
    isCancelled: () => real.isCancelled(),
    isCompletedExceptionally: () => real.isCompletedExceptionally(),
    isDone: () => real.isDone(),
    toString: () => real.toString(),
  };
  // @ts-expect-error a look-alike with KafkaFuture's methods is no KafkaFuture
  const fakeFuture: KafkaFuture<number> = lookAlike;
  void fakeFuture;
  // `await using` closes it: KafkaProducer is AsyncDisposable.
  const disposed = bareProducer[Symbol.asyncDispose]();
  expectTypeOf(disposed).toEqualTypeOf<Promise<void>>();
  void disposed;
  const future = await kafkaProducer.send({ record, callback });
  expectTypeOf(future).toEqualTypeOf<KafkaFuture<RecordMetadata>>();
  await kafkaProducer.send({ record });
  await kafkaProducer.send({ record, callback: null });
  // The record on its own, Java's send(record).
  await kafkaProducer.send(record);
  // @ts-expect-error send's record is required
  await kafkaProducer.send({ callback });
  // @ts-expect-error the callback is not a bare value: send(record, callback) is `{record, callback}`
  await kafkaProducer.send(record, callback);
  const metadata = await future.get();
  expectTypeOf(metadata).toEqualTypeOf<RecordMetadata>();
  // @ts-expect-error get's timeout, when given, is a Duration: undefined is no value
  await future.get(undefined);
  const done = future.isDone();
  expectTypeOf(done).toEqualTypeOf<boolean>();
  const failed = future.isCompletedExceptionally();
  expectTypeOf(failed).toEqualTypeOf<boolean>();
  const cancelled = future.cancel(true);
  expectTypeOf(cancelled).toEqualTypeOf<boolean>();
  void [metadata, done, failed, cancelled, future.isCancelled(), future.cancel({ mayInterruptIfRunning: false })];
  // Java's KafkaFuture members, each taking the bare value or its options object.
  const timed = await future.get(5000);
  expectTypeOf(timed).toEqualTypeOf<RecordMetadata>();
  const timedToo = await future.get({ timeout: Infinity });
  expectTypeOf(timedToo).toEqualTypeOf<RecordMetadata>();
  const now = future.getNow(null);
  expectTypeOf(now).toEqualTypeOf<RecordMetadata | null>();
  const nowToo = future.getNow({ valueIfAbsent: null });
  expectTypeOf(nowToo).toEqualTypeOf<RecordMetadata | null>();
  const offset: KafkaFuture<bigint> = future.thenApply((m) => m.offset);
  const offsetToo: KafkaFuture<bigint> = future.thenApply({ function: (m: RecordMetadata) => m.offset });
  const fn: KafkaFuture.BaseFunction<RecordMetadata, string> = (m) => m.topic;
  const topicFuture = future.thenApply(fn);
  expectTypeOf(topicFuture).toEqualTypeOf<KafkaFuture<string>>();
  const action: KafkaFuture.BiConsumer<RecordMetadata | null, unknown> = (m, e) => void [m, e];
  const same = future.whenComplete(action);
  expectTypeOf(same).toEqualTypeOf<KafkaFuture<RecordMetadata>>();
  const sameToo: KafkaFuture<RecordMetadata> = future.whenComplete({ action: (m, e) => void [m, e] });
  const stage = future.toCompletionStage();
  expectTypeOf(stage).toEqualTypeOf<Promise<RecordMetadata>>();
  const all = KafkaFuture.allOf([future, offset]);
  expectTypeOf(all).toEqualTypeOf<KafkaFuture<void>>();
  const allToo = KafkaFuture.allOf({ futures: [future] });
  expectTypeOf(allToo).toEqualTypeOf<KafkaFuture<void>>();
  const completed = KafkaFuture.completedFuture(1);
  expectTypeOf(completed).toEqualTypeOf<KafkaFuture<number>>();
  const completedToo = KafkaFuture.completedFuture({ value: 'v' });
  expectTypeOf(completedToo).toEqualTypeOf<KafkaFuture<string>>();
  const text = future.toString();
  expectTypeOf(text).toEqualTypeOf<string>();
  void [timed, timedToo, now, nowToo, offsetToo, topicFuture, same, sameToo, stage, all, allToo, completed, completedToo, text];
  // A plain object is always the options object: an object value goes by name.
  const objectValue = KafkaFuture.completedFuture({ value: { key: 'k', value: 'v' } });
  expectTypeOf(objectValue).toEqualTypeOf<KafkaFuture<{ key: string; value: string }>>();
  const objectNow = future.getNow({ valueIfAbsent: now });
  expectTypeOf(objectNow).toEqualTypeOf<RecordMetadata | null>();
  const arrayValue = KafkaFuture.completedFuture([1, 2]);
  expectTypeOf(arrayValue).toEqualTypeOf<KafkaFuture<number[]>>();
  void [objectValue, objectNow, arrayValue];
  // @ts-expect-error a bare plain object is the options object, not the value
  KafkaFuture.completedFuture({ key: 'k', value: 'v' });
  // @ts-expect-error generic code passes its value by name: a T may be a plain object
  const wrap = <V>(x: V): KafkaFuture<V> => KafkaFuture.completedFuture(x);
  // By name, an unconstrained generic value type-checks.
  const wrapByName = <V>(x: V): KafkaFuture<V> => KafkaFuture.completedFuture({ value: x });
  expectTypeOf(wrapByName(1)).toEqualTypeOf<KafkaFuture<number>>();
  void [wrap, wrapByName];
  if (now !== null) {
    // @ts-expect-error an instance of the caller's class is passed to getNow by name in TypeScript
    future.getNow(now);
  }
  // A bare value infers its widened type, as Java's KafkaFuture<Integer>.
  let counter = KafkaFuture.completedFuture(0);
  counter = counter.thenApply((v) => v + 1);
  let flag = KafkaFuture.completedFuture(true);
  flag = KafkaFuture.completedFuture(false);
  let label = KafkaFuture.completedFuture('a');
  label = KafkaFuture.completedFuture('b');
  const fallbacks: [number | null, string | null, boolean | null] = [
    KafkaFuture.completedFuture(1).getNow(0),
    KafkaFuture.completedFuture('a').getNow({ valueIfAbsent: 'b' }),
    KafkaFuture.completedFuture(true).getNow(false),
  ];
  void [counter, flag, label, fallbacks];
  // The built-in classes no plain object can be are taken bare too.
  const map = KafkaFuture.completedFuture(new Map<string, number>());
  expectTypeOf(map).toEqualTypeOf<KafkaFuture<Map<string, number>>>();
  const set = KafkaFuture.completedFuture(new Set<string>());
  expectTypeOf(set).toEqualTypeOf<KafkaFuture<Set<string>>>();
  const date = KafkaFuture.completedFuture(new Date(0));
  expectTypeOf(date).toEqualTypeOf<KafkaFuture<Date>>();
  const buffer = KafkaFuture.completedFuture(Buffer.from('x'));
  expectTypeOf(buffer).toExtend<KafkaFuture<Buffer>>();
  const bytes = KafkaFuture.completedFuture(new Uint8Array(2));
  expectTypeOf(bytes).toExtend<KafkaFuture<Uint8Array>>();
  const raw = KafkaFuture.completedFuture(new ArrayBuffer(2));
  expectTypeOf(raw).toEqualTypeOf<KafkaFuture<ArrayBuffer>>();
  const fnValue: KafkaFuture<() => number> = KafkaFuture.completedFuture(() => 1);
  const bufferNow = buffer.getNow(Buffer.alloc(0));
  expectTypeOf(bufferNow).toExtend<Buffer | null>();
  const mapNow = map.getNow(new Map<string, number>());
  expectTypeOf(mapNow).toEqualTypeOf<Map<string, number> | null>();
  void [set, date, bytes, raw, fnValue, bufferNow, mapNow];
  /** A class of the caller's own: its instance goes by name in TypeScript (plain JavaScript also takes it bare). */
  class Box {
    constructor(readonly n: number) {}
  }
  const boxed = KafkaFuture.completedFuture({ value: new Box(1) });
  expectTypeOf(boxed).toEqualTypeOf<KafkaFuture<Box>>();
  void boxed;
  // @ts-expect-error a class instance is passed by name in TypeScript
  KafkaFuture.completedFuture(new Box(1));
  // @ts-expect-error undefined is no value
  KafkaFuture.completedFuture(undefined);
  // @ts-expect-error a plain object is the options object, a boolean valueOf notwithstanding
  KafkaFuture.completedFuture({ valueOf: () => true });
  // The value's own type is kept: a branded primitive, a literal union open to any string.
  type TopicId = string & { readonly brand: 'TopicId' };
  type Offset = number & { readonly brand: 'Offset' };
  type Compression = 'gzip' | 'snappy' | (string & {});
  const topicId = 'orders' as TopicId;
  const brandedOffset = 7 as Offset;
  const codec: Compression = 'zstd';
  const idFuture = KafkaFuture.completedFuture(topicId);
  expectTypeOf(idFuture).toEqualTypeOf<KafkaFuture<TopicId>>();
  const offsetFuture = KafkaFuture.completedFuture(brandedOffset);
  expectTypeOf(offsetFuture).toEqualTypeOf<KafkaFuture<Offset>>();
  const codecFuture = KafkaFuture.completedFuture(codec);
  expectTypeOf(codecFuture).toExtend<KafkaFuture<Compression>>();
  const codecLength: KafkaFuture<number> = codecFuture.thenApply((v) => v.length);
  const idNow = idFuture.getNow(topicId);
  expectTypeOf(idNow).toEqualTypeOf<TopicId | null>();
  const codecNow = codecFuture.getNow('gzip');
  expectTypeOf(codecNow).toExtend<Compression | null>();
  const numberFuture = KafkaFuture.completedFuture(brandedOffset as number);
  expectTypeOf(numberFuture).toEqualTypeOf<KafkaFuture<number>>();
  const booleanFuture = KafkaFuture.completedFuture(Math.random() > 0.5);
  expectTypeOf(booleanFuture).toEqualTypeOf<KafkaFuture<boolean>>();
  void [offsetFuture, codecLength, idNow, codecNow, numberFuture, booleanFuture];
  // @ts-expect-error cancel's mayInterruptIfRunning is required, as Java's
  future.cancel();
  // @ts-expect-error thenApply's function is called positionally with one value
  future.thenApply((a: RecordMetadata, b: bigint) => a.offset + b);
  // @ts-expect-error get's timeout is a Duration
  await future.get('5000');
  const unknown = RecordMetadata.UNKNOWN_PARTITION;
  expectTypeOf(unknown).toEqualTypeOf<-1>();
  void unknown;
  await kafkaProducer.flush();
  // @ts-expect-error flush takes no argument
  await kafkaProducer.flush(100);
  // partitionsFor: Java's List as an array, through a Promise.
  expectTypeOf(kafkaProducer.partitionsFor('t')).toEqualTypeOf<Promise<PartitionInfo[]>>();
  expectTypeOf(asInterface.partitionsFor({ topic: 't' })).toEqualTypeOf<Promise<PartitionInfo[]>>();
  // @ts-expect-error a topic is a string
  void kafkaProducer.partitionsFor(1);
  // metrics(): synchronous, Java's Map<MetricName, ? extends Metric>.
  const metrics = kafkaProducer.metrics();
  expectTypeOf(metrics).toEqualTypeOf<MetricNameMap<Metric>>();
  expectTypeOf(asInterface.metrics()).toEqualTypeOf<MetricNameMap<Metric>>();
  for (const [metricName, metric] of metrics) {
    expectTypeOf(metricName.tags()).toEqualTypeOf<Map<string, string | null>>();
    expectTypeOf(metric.metricValue()).toEqualTypeOf<unknown>();
  }
  const metricName = new MetricName({ name: 'n', group: 'g', description: '', tags: new Map([['client-id', 'c']]) });
  expectTypeOf(metrics.get(metricName)).toEqualTypeOf<Metric | null>();
  // A tag value may be null, as in Java's map, from a Map or a plain object.
  void new MetricName({ name: 'n', group: 'g', description: '', tags: new Map([['client-id', null]]) });
  void new MetricName({ name: 'n', group: 'g', description: '', tags: { 'client-id': null } });
  expectTypeOf(new MetricNameMap<number>()).toEqualTypeOf<MetricNameMap<number>>();
  expectTypeOf(metrics.size).toEqualTypeOf<number>();
  // @ts-expect-error size is a property, not a method
  metrics.size();
  const maybeEntries: Array<[MetricName, number]> | undefined = undefined as Array<[MetricName, number]> | undefined;
  // @ts-expect-error undefined is no entries: leave the argument out
  void new MetricNameMap<number>(maybeEntries);
  const kafkaMetric = new KafkaMetric({
    lock: null,
    metricName,
    valueProvider: { value: () => 1 },
    config: null,
    time: { milliseconds: () => 0 },
  });
  const asMetric: Metric = kafkaMetric;
  void asMetric;
  // @ts-expect-error metrics() takes no argument
  kafkaProducer.metrics(1);
  // TopicPartitionMap and TopicPartitionSet (js-only): keyed by value.
  const offsets = new TopicPartitionMap<bigint>([[new TopicPartition({ topic: 't', partition: 0 }), 5n]]);
  expectTypeOf(offsets.get(new TopicPartition({ topic: 't', partition: 0 }))).toEqualTypeOf<bigint | null>();
  expectTypeOf(offsets.set(new TopicPartition({ topic: 't', partition: 1 }), 6n)).toEqualTypeOf<TopicPartitionMap<bigint>>();
  for (const [tp, offset] of offsets) {
    expectTypeOf(tp).toEqualTypeOf<TopicPartition>();
    expectTypeOf(offset).toEqualTypeOf<bigint>();
  }
  // @ts-expect-error a TopicPartitionMap is keyed by TopicPartition only
  offsets.set('t-0', 1n);
  // size is a read-only property, as on Map and Set.
  expectTypeOf(offsets.size).toEqualTypeOf<number>();
  // @ts-expect-error size is a property, not a method
  offsets.size();
  // @ts-expect-error size is read-only
  offsets.size = 1;
  const partitions = new TopicPartitionSet([new TopicPartition({ topic: 't', partition: 0 })]);
  expectTypeOf(partitions.has(new TopicPartition({ topic: 't', partition: 0 }))).toEqualTypeOf<boolean>();
  expectTypeOf([...partitions]).toEqualTypeOf<TopicPartition[]>();
  // @ts-expect-error a TopicPartitionSet holds TopicPartitions only
  partitions.add({ topic: 't', partition: 0 });
  expectTypeOf(partitions.size).toEqualTypeOf<number>();
  // @ts-expect-error size is a property, not a method
  partitions.size();
  const closeArgs: CloseArgs = { timeout: 0 };
  await kafkaProducer.close(closeArgs);
  // @ts-expect-error undefined is no timeout: leave the argument out
  await kafkaProducer.close(undefined);
  // @ts-expect-error close(Duration)'s timeout is required in its options object
  await kafkaProducer.close({});
  const timeout: Duration = Infinity;
  await kafkaProducer.close(timeout);
  await kafkaProducer.close(5000);
  await kafkaProducer.close({ timeout: Infinity });
  await kafkaProducer.close();
  // @ts-expect-error the timeout is `timeout`, Java's name
  await kafkaProducer.close({ timeoutMs: 0 });
  // @ts-expect-error a timeout is milliseconds or a Temporal.Duration
  await kafkaProducer.close({ timeout: '5s' });
}
void produce;

// The errors: Java's extends chain, Java's message and cause constructor forms.
const sasl = new SaslAuthenticationError('bad credentials');
expectTypeOf(sasl).toExtend<AuthenticationError>();
const base = new KafkaError({ message: null, cause: sasl });
expectTypeOf(base).toEqualTypeOf<KafkaError>();
const fromCause = new KafkaError(sasl);
expectTypeOf(fromCause).toEqualTypeOf<KafkaError>();
const causeByName = new KafkaError({ cause: sasl });
expectTypeOf(causeByName).toEqualTypeOf<KafkaError>();
const empty = new KafkaError();
expectTypeOf(empty).toEqualTypeOf<KafkaError>();
const state = new IllegalStateError('closed');
expectTypeOf(state).toEqualTypeOf<IllegalStateError>();
// IllegalArgumentError is JavaScript's RangeError.
const range = new IllegalArgumentError({ message: 'bad' });
expectTypeOf(range).toExtend<RangeError>();
const execution = new ExecutionError({ message: 'failed', cause: null });
expectTypeOf(execution).toEqualTypeOf<ExecutionError>();
// Java's CancellationException extends IllegalStateException.
const cancellation = new CancellationError('cancelled');
expectTypeOf(cancellation).toExtend<IllegalStateError>();
void [cancellation, new CancellationError(), new CancellationError({ message: null })];
// A failed future's get() rejects with ExecutionError; the delivery error is its cause.
async function deliveryError(future: KafkaFuture<RecordMetadata>): Promise<KafkaError | null> {
  try {
    await future.get();
    return null;
  } catch (e) {
    if (e instanceof ExecutionError && e.cause instanceof KafkaError) return e.cause;
    throw e;
  }
}
void deliveryError;
const config = new ConfigError('Invalid value');
expectTypeOf(config).toEqualTypeOf<ConfigError>();
void [sasl, base, fromCause, causeByName, empty, state, range, execution, config];
// @ts-expect-error (message, options) is not a Java form: the cause is a named parameter
new KafkaError('outer', { cause: sasl });
// @ts-expect-error a bare cause is an Error
new KafkaError(5);
// @ts-expect-error TopicAuthorizationException has no (String, Throwable) constructor
new TopicAuthorizationError({ message: 'm', cause: sasl });
// @ts-expect-error ExecutionException has no (String) constructor
new ExecutionError('failed');
// @ts-expect-error QuotaViolationException has no (String) constructor: its one form is { metric, value, bound }
new QuotaViolationError('m');
// metric() is a KafkaMetric, an error the core reports included: its name comes from the core.
declare const quota: QuotaViolationError;
expectTypeOf(quota.metric()).toEqualTypeOf<KafkaMetric>();
// The payload constructors: Java's other parameters by name, beside message and cause.
const unauthorized = new TopicAuthorizationError({ unauthorizedTopics: ['a', 'b'] });
expectTypeOf(unauthorized.unauthorizedTopics()).toEqualTypeOf<Set<string>>();
void new TopicAuthorizationError({ message: 'm', unauthorizedTopics: new Set(['a']) });
// @ts-expect-error a payload is given by name only, never on its own
new TopicAuthorizationError(['a']);
// @ts-expect-error unauthorizedTopics is an iterable of strings
new TopicAuthorizationError({ unauthorizedTopics: [1] });
// A long payload taken is a bigint or a number; returned, a TopicPartitionMap<bigint>.
const tooLarge = new RecordTooLargeError({
  message: 'too large',
  recordTooLargePartitions: new TopicPartitionMap<bigint | number>([[new TopicPartition({ topic: 't', partition: 0 }), 1]]),
});
expectTypeOf(tooLarge.recordTooLargePartitions()).toEqualTypeOf<TopicPartitionMap<bigint> | null>();
// @ts-expect-error only a TopicPartitionMap is taken for a Map<TopicPartition, Long>
new RecordTooLargeError({ message: 'm', recordTooLargePartitions: new Map<TopicPartition, bigint>() });
const outOfRange = new OffsetOutOfRangeError({ offsetOutOfRangePartitions: new TopicPartitionMap<bigint>() });
expectTypeOf(outOfRange.offsetOutOfRangePartitions()).toEqualTypeOf<TopicPartitionMap<bigint>>();
expectTypeOf(outOfRange.partitions()).toEqualTypeOf<TopicPartitionSet>();
expectTypeOf(
  new NoOffsetForPartitionError({ partition: new TopicPartition({ topic: 't', partition: 0 }) }).partitions(),
).toEqualTypeOf<TopicPartitionSet>();
expectTypeOf(GroupAuthorizationError.forGroupId('g').groupId()).toEqualTypeOf<string | null>();
expectTypeOf(GroupAuthorizationError.forGroupId({ groupId: 'g' })).toEqualTypeOf<GroupAuthorizationError>();
expectTypeOf(new ThrottlingQuotaExceededError({ throttleTimeMs: 5, message: 'm' }).throttleTimeMs()).toEqualTypeOf<number>();
void new ConfigError({ name: 'linger.ms', value: true });
void new ConfigError({ name: 'linger.ms', value: 'x', message: 'bad' });
// @ts-expect-error ConfigException has no (String name) constructor
new ConfigError({ name: 'linger.ms' });
// @ts-expect-error a getter only reads
unauthorized.unauthorizedTopics(1);
// @ts-expect-error LogTruncationException has no (String) constructor
new LogTruncationError({ message: 'm' });
const truncated = new LogTruncationError({
  fetchOffsets: new TopicPartitionMap<bigint>(),
  divergentOffsets: new TopicPartitionMap([[new TopicPartition({ topic: 't', partition: 0 }), new OffsetAndMetadata(5n)]]),
});
expectTypeOf(truncated.divergentOffsets()).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata>>();
const offsetAndMetadata = new OffsetAndMetadata({ offset: 1, leaderEpoch: null, metadata: 'm' });
expectTypeOf(offsetAndMetadata.offset).toEqualTypeOf<bigint>();
expectTypeOf(offsetAndMetadata.leaderEpoch).toEqualTypeOf<number | null>();
// @ts-expect-error OffsetAndMetadata has no (offset, leaderEpoch) constructor
new OffsetAndMetadata({ offset: 1, leaderEpoch: 2 });
const deserialization = new RecordDeserializationError({
  origin: RecordDeserializationError.DeserializationExceptionOrigin.VALUE,
  partition: new TopicPartition({ topic: 't', partition: 0 }),
  offset: 1n,
  timestamp: -1,
  timestampType: TimestampType.CREATE_TIME,
  keyBuffer: null,
  valueBuffer: Buffer.from('v'),
  headers: [],
  message: 'failed',
  cause: null,
});
expectTypeOf(deserialization.origin()).toEqualTypeOf<RecordDeserializationError.DeserializationExceptionOrigin>();
expectTypeOf(deserialization.timestampType()).toEqualTypeOf<TimestampType>();
expectTypeOf(deserialization.keyBuffer()).toEqualTypeOf<Buffer | null>();
expectTypeOf(deserialization.offset()).toEqualTypeOf<bigint>();
expectTypeOf(deserialization.headers()).toEqualTypeOf<Headers>();
// Its headers, where Java takes Headers: a Headers, kept as it is, or Header
// objects and [key, value] pairs, mixed.
const deserializationArgs = {
  origin: RecordDeserializationError.DeserializationExceptionOrigin.KEY,
  partition: new TopicPartition({ topic: 't', partition: 0 }),
  offset: 1n,
  timestamp: -1,
  timestampType: TimestampType.CREATE_TIME,
  keyBuffer: Buffer.from('k'),
  valueBuffer: null,
  message: 'failed',
  cause: null,
};
void new RecordDeserializationError({ ...deserializationArgs, headers: built });
void new RecordDeserializationError({
  ...deserializationArgs,
  headers: [['k', null], new RecordHeader({ key: 'h', value: null }), ['v', Buffer.from('1')]],
});
// @ts-expect-error a pair's value is bytes or null: encode a string first
void new RecordDeserializationError({ ...deserializationArgs, headers: [['k', 'v']] });
expectTypeOf(TimestampType.forName('CreateTime')).toEqualTypeOf<TimestampType>();
const nullPartition = new TopicPartitionSet([null]);
expectTypeOf(nullPartition.has(null)).toEqualTypeOf<boolean>();
// An Error is not an options object: Java's ConfigException(Throwable) does not exist.
const caught = new Error('caught');
// @ts-expect-error a ConfigError takes no cause
new ConfigError(caught);
// @ts-expect-error nor a client error, although it has a string message
new ConfigError(sasl);
// @ts-expect-error a TopicAuthorizationError takes no cause either
new TopicAuthorizationError(caught);
// A class with a (cause) form takes the Error as its cause.
void new KafkaError(caught);
/** A caller's subclass of an abstract error base. */
class MyRetriable extends RetriableError {}
void new MyRetriable('m');
// @ts-expect-error Java's RetriableError is abstract: caught and subclassed, never constructed
new RetriableError('m');

// The config classes' constants and the security enums.
const mechanism = SaslConfigs.SASL_MECHANISM;
expectTypeOf(mechanism).toEqualTypeOf<string>();
const truststore = SslConfigs.SSL_TRUSTSTORE_CERTIFICATES_CONFIG;
expectTypeOf(truststore).toEqualTypeOf<string>();
// A constant Set is a read-only set.
const reconfigurable = SslConfigs.RECONFIGURABLE_CONFIGS;
expectTypeOf(reconfigurable).toEqualTypeOf<ReadonlySet<string>>();
// @ts-expect-error a read-only set has no add
SslConfigs.RECONFIGURABLE_CONFIGS.add('x');
const auth = SslClientAuth.forConfig('required');
expectTypeOf(auth).toEqualTypeOf<SslClientAuth | null>();
const named = SslClientAuth.forConfig({ key: null });
expectTypeOf(named).toEqualTypeOf<SslClientAuth | null>();
const protocol = SecurityProtocol.forName('sasl_ssl');
expectTypeOf(protocol).toEqualTypeOf<SecurityProtocol>();
const byName = SecurityProtocol.forName({ name: 'ssl' });
expectTypeOf(byName).toEqualTypeOf<SecurityProtocol>();
const byId = SecurityProtocol.forId({ id: 1 });
expectTypeOf(byId).toEqualTypeOf<SecurityProtocol | null>();
void [named, byName, byId];
const protocolId = protocol.id;
expectTypeOf(protocolId).toEqualTypeOf<number>();
void [mechanism, truststore, reconfigurable, auth, protocolId];
// java.lang.Enum's members.
const protocolName = protocol.name();
expectTypeOf(protocolName).toEqualTypeOf<string>();
const protocolOrdinal = protocol.ordinal();
expectTypeOf(protocolOrdinal).toEqualTypeOf<number>();
const sasl2 = SecurityProtocol.valueOf('SASL_SSL');
expectTypeOf(sasl2).toEqualTypeOf<SecurityProtocol>();
const ssl2 = SecurityProtocol.valueOf({ name: 'SSL' });
expectTypeOf(ssl2).toEqualTypeOf<SecurityProtocol>();
const authName = SslClientAuth.NONE.name();
expectTypeOf(authName).toEqualTypeOf<string>();
const authOrdinal = SslClientAuth.NONE.ordinal();
expectTypeOf(authOrdinal).toEqualTypeOf<number>();
const authValues = SslClientAuth.values();
expectTypeOf(authValues).toEqualTypeOf<SslClientAuth[]>();
const none = SslClientAuth.valueOf('NONE');
expectTypeOf(none).toEqualTypeOf<SslClientAuth>();
const protocolJson = protocol.toJSON();
expectTypeOf(protocolJson).toEqualTypeOf<string>();
void [protocolName, protocolOrdinal, sasl2, ssl2, authName, authOrdinal, authValues, none, protocolJson];
// @ts-expect-error name is Enum's name(), a method
const notAField: string = protocol.name;
void notAField;
// @ts-expect-error a constant is read-only
SslConfigs.SSL_PROTOCOL_CONFIG = 'x';
// @ts-expect-error ProducerConfig holds Java's constants only: its constructor is private
new ProducerConfig();

// Made by the client only: the constructors are private, and the library's
// own factories and methods are left out of the declarations (stripInternal).
const fields = {
  topic: 't',
  partition: 0,
  hasOffset: true,
  offset: 0n,
  hasTimestamp: true,
  timestamp: 0n,
  serializedKeySize: -1,
  serializedValueSize: -1,
};
// @ts-expect-error RecordMetadata's public constructor is Java's, not the fields the client reads
new RecordMetadata(fields);
// @ts-expect-error KafkaFuture's constructor is private
new KafkaFuture();
// @ts-expect-error SecurityProtocol's constructor is private
new SecurityProtocol(0, 0, 'PLAINTEXT');
// @ts-expect-error SslClientAuth's constructor is private
new SslClientAuth(0, 'NONE');
// @ts-expect-error RecordMetadata.internalCreate is the library's own, not declared
RecordMetadata.internalCreate(fields);
// @ts-expect-error KafkaFuture.internalCreate is the library's own, not declared
KafkaFuture.internalCreate(true);
// @ts-expect-error KafkaFuture's internalComplete is the library's own, not declared
(null as unknown as KafkaFuture<string>).internalComplete('v', null);
// @ts-expect-error ProducerRecord's internalToNative is the library's own, not declared
record.internalToNative();
// @ts-expect-error Headers' setReadOnly is the library's own, not declared
built.setReadOnly();
// @ts-expect-error Headers' isReadOnly is the library's own, not declared
built.isReadOnly();
// @ts-expect-error Headers' internalToNative is the library's own, not declared
built.internalToNative();
// @ts-expect-error no underscore member is left either
record._toNative();

// The fields of a data object are read-only.
// @ts-expect-error topic is a readonly field
record.topic = 'other';
const delivered = null as unknown as RecordMetadata;
// @ts-expect-error offset is a readonly field
delivered.offset = 1;

// @ts-expect-error a ProducerRecord needs a topic
new ProducerRecord({ value: 'v' });
// @ts-expect-error a ProducerRecord needs a value, which every Java constructor takes
new ProducerRecord({ topic: 't' });
// @ts-expect-error no Java constructor takes a partition without a key
new ProducerRecord({ topic: 't', partition: 0, value: 'v' });
// @ts-expect-error no Java constructor takes a timestamp without a partition
new ProducerRecord({ topic: 't', timestamp: 5, key: null, value: 'v' });
// @ts-expect-error no Java constructor takes headers without a partition
new ProducerRecord({ topic: 't', key: null, value: 'v', headers });
// A variable is checked as well: a form's other keys are closed.
const loose = { topic: 't', partition: 0, value: 'v' };
// @ts-expect-error (topic, partition, value) is no Java constructor
new ProducerRecord(loose);
// @ts-expect-error ProducerRecord takes no bare value: Java has no one-parameter constructor
new ProducerRecord('t');
// A record's key and value are what the serializers take; an omitted or a
// null one binds never, through a signature per null combination, so every
// producer sends it.
expectTypeOf(new ProducerRecord({ topic: 't', key: 1, value: 'v' })).toEqualTypeOf<ProducerRecord<number, string>>();
expectTypeOf(new ProducerRecord({ topic: 't', value: 'v' })).toEqualTypeOf<ProducerRecord<never, string>>();
expectTypeOf(new ProducerRecord({ topic: 't', value: null })).toEqualTypeOf<ProducerRecord<never, never>>();
expectTypeOf(new ProducerRecord({ topic: 't', key: null, value: null })).toEqualTypeOf<ProducerRecord<never, never>>();
expectTypeOf(new ProducerRecord({ topic: 't', key: null, value: 'v' })).toEqualTypeOf<ProducerRecord<never, string>>();
expectTypeOf(new ProducerRecord({ topic: 't', key: 1, value: null })).toEqualTypeOf<ProducerRecord<number, never>>();
expectTypeOf(new ProducerRecord({ topic: 't', partition: 0, key: null, value: null })).toEqualTypeOf<ProducerRecord<never, never>>();
expectTypeOf(new ProducerRecord({ topic: 't', partition: 0, timestamp: 1, key: null, value: 'v' })).toEqualTypeOf<
  ProducerRecord<never, string>
>();
expectTypeOf(new ProducerRecord({ topic: 't', partition: 0, key: 1, value: null, headers: null })).toEqualTypeOf<
  ProducerRecord<number, never>
>();
expectTypeOf(new ProducerRecord({ topic: 't', partition: 0, timestamp: 1, key: null, value: null, headers: null })).toEqualTypeOf<
  ProducerRecord<never, never>
>();
// A key or value that may be null binds its type without null.
declare const maybeKey: string | null;
expectTypeOf(new ProducerRecord({ topic: 't', key: maybeKey, value: maybeKey })).toEqualTypeOf<ProducerRecord<string, string>>();
// send() takes the ProducerRecord<K, V> of the producer's serializers: a null
// key or value fits any producer.
async function nullRecords(typedProducer: KafkaProducer<string, string>): Promise<void> {
  await typedProducer.send(new ProducerRecord({ topic: 't', key: null, value: null }));
  await typedProducer.send({ record: new ProducerRecord({ topic: 't', key: null, value: 'v' }), callback: null });
  // @ts-expect-error a number key goes to no producer of string keys
  await typedProducer.send(new ProducerRecord({ topic: 't', key: 1, value: 'v' }));
}
void nullRecords;
// Covariant: a record of narrower types is a record of wider ones.
const wider: ProducerRecord<number | string, unknown> = new ProducerRecord({ topic: 't', key: 1, value: { a: 1 } });
void wider;
// @ts-expect-error a config value is a string, a number, a boolean, a bigint or an array of them
new KafkaProducer({ 'linger.ms': {} });
// @ts-expect-error a callback takes one object, ({ metadata, exception })
const badCallback: Callback = (metadata: string) => void metadata;
void badCallback;
// A callback may return a Promise, which the producer awaits.
const asyncCallback: Callback = async ({ exception }) => {
  if (exception !== null) await Promise.resolve(exception.message);
};
void asyncCallback;
// A callback may return any value, which the producer ignores (Java's void
// onCompletion takes an expression lambda such as (m, e) -> list.add(m)).
const seen: RecordMetadata[] = [];
const pushCallback: Callback = ({ metadata }) => seen.push(metadata);
const valueAsyncCallback: Callback = async () => 42;
void pushCallback;
void valueAsyncCallback;

// The private files are not entry points, and have no declarations.
// @ts-expect-error dist/internal/config.js is not exported
import('@confluentinc/kafka-javascript/dist/internal/config');
// @ts-expect-error dist/internal/errors.js is not exported
import('@confluentinc/kafka-javascript/dist/internal/errors');

// RecordMetadata and the error classes are checked by name, not by shape
// (JS conventions, Stability): each has a private member of its own.
// @ts-expect-error an object literal with RecordMetadata's fields is no RecordMetadata
const literalMetadata: RecordMetadata = {
  topic: 't',
  partition: 0,
  offset: 0n,
  hasOffset: true,
  timestamp: 0n,
  hasTimestamp: true,
  serializedKeySize: -1,
  serializedValueSize: -1,
};
void literalMetadata;
// @ts-expect-error a plain Error with a KafkaError's members is no KafkaError
const literalError: KafkaError = Object.assign(new Error('x'), { cause: undefined });
void literalError;
// @ts-expect-error two error classes with the same public members are not interchangeable
const otherError: TopicAuthorizationError = new SaslAuthenticationError('x');
void otherError;

// The common value types: TopicPartition and Node are data classes (readonly
// fields), PartitionInfo keeps Java's methods.
const tp = new TopicPartition({ topic: 't', partition: 0 });
expectTypeOf(tp.topic).toEqualTypeOf<string | null>();
expectTypeOf(tp.partition).toEqualTypeOf<number>();
expectTypeOf(tp.toJSON()).toEqualTypeOf<{ topic: string | null; partition: number }>();
// @ts-expect-error a TopicPartition's fields are readonly
tp.partition = 1;
// @ts-expect-error an object literal with TopicPartition's fields is no TopicPartition
const literalTp: TopicPartition = { topic: 't', partition: 0, toJSON: () => ({ topic: 't', partition: 0 }) };
void literalTp;
const node = new Node({ id: 1, host: 'h', port: 9092, rack: null });
expectTypeOf(node.rack).toEqualTypeOf<string | null>();
expectTypeOf(node.isEmpty).toEqualTypeOf<boolean>();
expectTypeOf(Node.noNode()).toEqualTypeOf<Node>();
// @ts-expect-error isFenced needs the rack, as Java's constructors do
void new Node({ id: 1, host: 'h', port: 9092, isFenced: true });
declare const info: PartitionInfo;
expectTypeOf(info.topic()).toEqualTypeOf<string | null>();
expectTypeOf(info.leader()).toEqualTypeOf<Node | null>();
// @ts-expect-error Java's constructors take the leader and the replicas too
void new PartitionInfo({ topic: 't' });
// A Java Node[] taken is any iterable of Node; one returned an array.
const builtInfo = new PartitionInfo({ topic: 't', partition: 0, leader: node, replicas: new Set([node]), inSyncReplicas: [node] });
expectTypeOf(builtInfo.replicas()).toEqualTypeOf<Node[] | null>();
expectTypeOf(builtInfo.equals(info)).toEqualTypeOf<boolean>();
expectTypeOf(builtInfo.hashCode()).toEqualTypeOf<number>();
expectTypeOf(tp.equals({ obj: tp })).toEqualTypeOf<boolean>();
expectTypeOf(node.hashCode()).toEqualTypeOf<number>();
// RecordMetadata's public constructor is Java's: a long takes a bigint or a number.
const builtMetadata = new RecordMetadata({
  topicPartition: tp,
  baseOffset: 15n,
  batchIndex: 3,
  timestamp: 1,
  serializedKeySize: -1,
  serializedValueSize: 5,
});
expectTypeOf(builtMetadata.offset).toEqualTypeOf<bigint>();
expectTypeOf(KafkaProducer.NETWORK_THREAD_PREFIX).toEqualTypeOf<string>();
expectTypeOf(KafkaProducer.PRODUCER_METRIC_GROUP_NAME).toEqualTypeOf<string>();

// Serializers: the producer's type arguments are inferred from them, and an
// omitted (or null) serializer binds Uint8Array.
/** A value of the caller's own type, which a serializer of its own writes. */
interface Order {
  id: number;
}
// The built-in classes, built with new, are serializers of their types
// (javascript/CLAUDE.md, JavaScript Binding Conventions, Serialization).
expectTypeOf(new StringSerializer()).toMatchTypeOf<Serializer<string>>();
expectTypeOf(new LongSerializer()).toMatchTypeOf<Serializer<bigint | number>>();
expectTypeOf(new UUIDSerializer()).toMatchTypeOf<Serializer<string>>();
expectTypeOf(new VoidSerializer()).toMatchTypeOf<Serializer<null>>();
// @ts-expect-error a LongSerializer takes no string
void new LongSerializer().serialize({ topic: 't', headers: new Headers(), data: '1' });
const viaFactory: ProducerConfigs = { 'key.serializer': () => new StringSerializer(), 'value.serializer': () => new StringSerializer() };
void viaFactory;
// A configuration typed as ProducerConfigs has lost its functions' types:
// the producer is typed as bytes.
expectTypeOf(new KafkaProducer(viaFactory)).toEqualTypeOf<KafkaProducer<Uint8Array, Uint8Array>>();
// The config keys bind the type their functions return, as arguments do
// (JS conventions, Class family): the README's "the same through the configuration".
expectTypeOf(
  new KafkaProducer({ ...configs, 'key.serializer': () => new StringSerializer(), 'value.serializer': () => new StringSerializer() }),
).toEqualTypeOf<KafkaProducer<string, string>>();
expectTypeOf(new KafkaProducer({ configs: { ...configs, 'value.serializer': () => new StringSerializer() } })).toEqualTypeOf<
  KafkaProducer<Uint8Array, string>
>();
expectTypeOf(new KafkaProducer({ ...configs, 'key.serializer': null })).toEqualTypeOf<KafkaProducer<Uint8Array, Uint8Array>>();
expectTypeOf(
  new KafkaProducer({
    configs: { ...configs, 'key.serializer': () => new StringSerializer() },
    keySerializer: null,
    valueSerializer: null,
  }),
).toEqualTypeOf<KafkaProducer<string, Uint8Array>>();
// create() takes the constructor's types, its serde config functions may
// return a Promise, and it returns a Promise of the producer: a forgotten
// await is a missing method.
async function createWaitsForTheSerdeFunctions(): Promise<void> {
  const awaited = KafkaProducer.create({
    ...configs,
    'key.serializer': async () => new StringSerializer(),
    'value.serializer': () => new StringSerializer(),
  });
  expectTypeOf(awaited).toEqualTypeOf<Promise<KafkaProducer<string, string>>>();
  expectTypeOf(KafkaProducer.create({ configs })).toEqualTypeOf<Promise<KafkaProducer<Uint8Array, Uint8Array>>>();
  expectTypeOf(
    KafkaProducer.create({
      configs: { ...configs, 'key.serializer': () => new StringSerializer() },
      keySerializer: null,
      valueSerializer: null,
    }),
  ).toEqualTypeOf<Promise<KafkaProducer<string, Uint8Array>>>();
  expectTypeOf(KafkaProducer.create({ configs, keySerializer: new StringSerializer(), valueSerializer: null })).toEqualTypeOf<
    Promise<KafkaProducer<string, Uint8Array>>
  >();
  // @ts-expect-error a Promise of the producer has no send(): await it
  void awaited.send(new ProducerRecord({ topic: 't', key: 'k', value: 'v' }));
  const producer = await awaited;
  await producer.send(new ProducerRecord({ topic: 't', key: 'k', value: 'v' }));
  await producer.close();
}
void createWaitsForTheSerdeFunctions;
async function serializersFromTheConfiguration(): Promise<void> {
  const same = new KafkaProducer({
    ...configs,
    'key.serializer': () => new StringSerializer(),
    'value.serializer': () => new StringSerializer(),
  });
  await same.send(new ProducerRecord({ topic: 't', key: 'k', value: 'v' }));
  // @ts-expect-error a string serializer takes no number
  await same.send(new ProducerRecord({ topic: 't', key: 1, value: 'v' }));
  await same.close();
}
void serializersFromTheConfiguration;
const orderSerializer: Serializer<Order> = {
  // A serializer may return a Promise, which send() awaits.
  serialize: async ({ topic, headers, data }) => {
    expectTypeOf(topic).toEqualTypeOf<string>();
    expectTypeOf(headers).toEqualTypeOf<Headers>();
    expectTypeOf(data).toEqualTypeOf<Order | null>();
    return Promise.resolve(Buffer.from(JSON.stringify(data)));
  },
  close: () => undefined,
};
// @ts-expect-error a serializer returns bytes, not a string
const textSerializer: Serializer<string> = { serialize: ({ data }) => data };
void textSerializer;
async function serializers(): Promise<void> {
  const typed = new KafkaProducer({ configs, keySerializer: new StringSerializer(), valueSerializer: orderSerializer });
  expectTypeOf(typed).toEqualTypeOf<KafkaProducer<string, Order>>();
  await typed.send(new ProducerRecord({ topic: 't', key: 'k', value: { id: 1 } }));
  await typed.send({ record: new ProducerRecord({ topic: 't', key: null, value: null }), callback: null });
  // @ts-expect-error a number key for a string serializer
  await typed.send(new ProducerRecord({ topic: 't', key: 1, value: { id: 1 } }));
  const bytes = new KafkaProducer({ configs });
  expectTypeOf(bytes).toEqualTypeOf<KafkaProducer<Uint8Array, Uint8Array>>();
  expectTypeOf(new KafkaProducer(configs)).toEqualTypeOf<KafkaProducer<Uint8Array, Uint8Array>>();
  await bytes.send(new ProducerRecord({ topic: 't', key: Buffer.from('k'), value: null }));
  const half = new KafkaProducer({ configs, keySerializer: null, valueSerializer: new StringSerializer() });
  expectTypeOf(half).toEqualTypeOf<KafkaProducer<Uint8Array, string>>();
  // @ts-expect-error Java's forms take both serializers or neither
  void new KafkaProducer({ configs, keySerializer: new StringSerializer() });
  // @ts-expect-error a constructor argument is an instance, not the class (did you forget `new`?)
  void new KafkaProducer({ configs, keySerializer: StringSerializer, valueSerializer: null });
  // @ts-expect-error a serializer is an object, not the function that makes one
  void new KafkaProducer({ configs, keySerializer: () => new StringSerializer(), valueSerializer: null });
  // @ts-expect-error a class in a serde config key: the key takes the function that builds one
  void new KafkaProducer({ ...configs, 'key.serializer': StringSerializer });
  await Promise.all([typed.close(), bytes.close(), half.close()]);
}
void serializers;

// MockProducer: Java's Producer, over the FFI's mock. Its type arguments are
// inferred from its serializers; a mock built without them is the one place
// a type argument is written.
async function mocks(): Promise<void> {
  const typed = new MockProducer({
    autoComplete: true,
    partitioner: null,
    keySerializer: new StringSerializer(),
    valueSerializer: orderSerializer,
  });
  expectTypeOf(typed).toEqualTypeOf<MockProducer<string, Order>>();
  const asInterface: Producer<string, Order> = typed;
  expectTypeOf(asInterface.send).returns.toEqualTypeOf<Promise<KafkaFuture<RecordMetadata>>>();
  await typed.send(new ProducerRecord({ topic: 't', key: 'k', value: { id: 1 } }));
  // @ts-expect-error a number key for a string serializer
  await typed.send(new ProducerRecord({ topic: 't', key: 1, value: { id: 1 } }));
  expectTypeOf(typed.history()).toEqualTypeOf<Array<ProducerRecord<string, Order>>>();
  expectTypeOf(typed.completeNext()).toEqualTypeOf<boolean>();
  expectTypeOf(typed.errorNext(new Error('e'))).toEqualTypeOf<boolean>();
  expectTypeOf(typed.errorNext({ e: null })).toEqualTypeOf<boolean>();
  expectTypeOf(typed.closed()).toEqualTypeOf<boolean>();
  expectTypeOf(typed.flushed()).toEqualTypeOf<boolean>();
  typed.setSendException(new KafkaError('send'));
  typed.setFlushException({ flushException: null });
  typed.setPartitionsForException(null);
  typed.setCloseException({ closeException: new Error('close') });
  // @ts-expect-error an error to throw is an Error
  typed.setSendException('boom');
  typed.clear();
  // Java's MockProducer() binds nothing: the type arguments are written.
  const untyped: MockProducer<string, string> = new MockProducer<string, string>();
  await untyped.send(new ProducerRecord({ topic: 't', key: 'k', value: 'v' }));
  // The partitioner is Java's untranslated Partitioner, a placeholder.
  const partitioner: Partitioner = { partition: () => 0 };
  void new MockProducer({ autoComplete: false, partitioner, keySerializer: null, valueSerializer: null });
  // @ts-expect-error Java's forms take all four parameters or none
  void new MockProducer({ autoComplete: true });
  // @ts-expect-error a mock's cluster is always empty: Java's Cluster form is left out
  void new MockProducer({ cluster: null, autoComplete: true, partitioner: null, keySerializer: null, valueSerializer: null });
  await using disposed = new MockProducer<Uint8Array, Uint8Array>();
  void disposed;
  await Promise.all([typed.close(), untyped.close()]);
}
void mocks;

// The consumer's value types. A ConsumerRecord's type arguments come from its
// key and value, a null one binding never, and it is covariant in both.
const shortRecord = new ConsumerRecord({ topic: 't', partition: 0, offset: 0, key: 'k', value: 1 });
expectTypeOf(shortRecord).toEqualTypeOf<ConsumerRecord<string, number>>();
expectTypeOf(shortRecord.offset).toEqualTypeOf<bigint>();
expectTypeOf(shortRecord.leaderEpoch).toEqualTypeOf<number | null>();
const nullKey = new ConsumerRecord({ topic: 't', partition: 0, offset: 0, key: null, value: 1 });
expectTypeOf(nullKey).toEqualTypeOf<ConsumerRecord<never, number>>();
const tombstone = new ConsumerRecord({ topic: 't', partition: 0, offset: 0n, key: 'k', value: null });
expectTypeOf(tombstone).toEqualTypeOf<ConsumerRecord<string, never>>();
const longRecord = new ConsumerRecord({
  topic: 't',
  partition: 0,
  offset: 0n,
  timestamp: 0n,
  timestampType: TimestampType.CREATE_TIME,
  serializedKeySize: 1,
  serializedValueSize: 1,
  key: 'k',
  value: 2n,
  headers: [['h', null]],
  leaderEpoch: null,
  deliveryCount: 1,
});
expectTypeOf(longRecord).toEqualTypeOf<ConsumerRecord<string, bigint>>();
expectTypeOf(longRecord.headers).toEqualTypeOf<Headers>();
const widerRecord: ConsumerRecord<string | Buffer, unknown> = shortRecord;
void [nullKey, tombstone, widerRecord];
// @ts-expect-error a record's fields are read-only
shortRecord.topic = 'x';
// @ts-expect-error Java's forms take the headers only with every field of the long form
new ConsumerRecord({ topic: 't', partition: 0, offset: 0, key: null, value: null, headers: [] });
const records = new ConsumerRecords({
  records: new TopicPartitionMap([[new TopicPartition({ topic: 't', partition: 0 }), [shortRecord]]]),
  nextOffsets: new TopicPartitionMap<OffsetAndMetadata>(),
});
// A partition's records may be any iterable, such as a Set.
const recordsFromSet = new ConsumerRecords({
  records: new TopicPartitionMap([[new TopicPartition({ topic: 't', partition: 0 }), new Set([shortRecord])]]),
  nextOffsets: new TopicPartitionMap<OffsetAndMetadata>(),
});
expectTypeOf(recordsFromSet).toEqualTypeOf<ConsumerRecords<string, number>>();
expectTypeOf(records.records('t')).toEqualTypeOf<Array<ConsumerRecord<string, number>>>();
expectTypeOf(records.records({ partition: new TopicPartition({ topic: 't', partition: 0 }) })).toEqualTypeOf<
  Array<ConsumerRecord<string, number>>
>();
expectTypeOf(records.nextOffsets()).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata>>();
expectTypeOf(records.partitions()).toEqualTypeOf<TopicPartitionSet>();
for (const record of records) expectTypeOf(record).toEqualTypeOf<ConsumerRecord<string, number>>();
expectTypeOf(ConsumerRecords.empty<string, string>()).toEqualTypeOf<ConsumerRecords<string, string>>();
const closeOptions = new CloseOptions({ operation: CloseOptions.GroupMembershipOperation.LEAVE_GROUP, timeout: 5000 });
expectTypeOf(closeOptions.timeout()).toEqualTypeOf<number | null>();
expectTypeOf(
  CloseOptions.timeout({ timeout: 5000 }).withGroupMembershipOperation({ operation: CloseOptions.GroupMembershipOperation.DEFAULT }),
).toEqualTypeOf<CloseOptions>();
expectTypeOf(closeOptions.groupMembershipOperation()).toEqualTypeOf<CloseOptions.GroupMembershipOperation>();
expectTypeOf(GroupProtocol.of({ name: 'consumer' })).toEqualTypeOf<GroupProtocol>();
expectTypeOf(new SubscriptionPattern({ pattern: 't.*' }).pattern()).toEqualTypeOf<string>();
expectTypeOf(new OffsetAndTimestamp({ offset: 1, timestamp: 2 }).leaderEpoch()).toEqualTypeOf<number | null>();
const listener: ConsumerRebalanceListener = {
  onPartitionsRevoked: async ({ partitions }) => void partitions.size,
  onPartitionsAssigned: ({ partitions }) => partitions.size,
};
void listener;
// @ts-expect-error onPartitionsAssigned is required, as Java's abstract method is
const halfListener: ConsumerRebalanceListener = { onPartitionsRevoked: () => undefined };
void halfListener;
const commitCallback: OffsetCommitCallback = ({ offsets, exception }) => void [offsets, exception];
void commitCallback;
const consumerConfigs: ConsumerConfigs = { 'group.id': 'g', 'group.protocol': 'consumer', 'any.other.key': 1 };
expectTypeOf(ConsumerConfig.GROUP_ID_CONFIG).toEqualTypeOf<string>();
void consumerConfigs;
// @ts-expect-error ConsumerConfig holds Java's constants only: its constructor is private
new ConsumerConfig();
// @ts-expect-error ConsumerGroupMetadata's constructor is private: instances come from the consumer's groupMetadata()
new ConsumerGroupMetadata('g', 1, 'm', null);
// @ts-expect-error GroupProtocol's constructor is private
new GroupProtocol(0, 'CLASSIC');
// @ts-expect-error ConsumerGroupMetadata.internalCreate is the library's own, not declared
ConsumerGroupMetadata.internalCreate('g', 1, 'm', null);

// The consumer: its two constructor forms, the types it returns, Buffers
// without deserializers.
async function consumerUsage(): Promise<void> {
  const configs: ConsumerConfigs = { 'bootstrap.servers': 'localhost:9092', 'group.id': 'g', 'group.protocol': 'consumer' };
  const consumer = new KafkaConsumer({ configs });
  expectTypeOf(consumer).toEqualTypeOf<KafkaConsumer<Buffer, Buffer>>();
  expectTypeOf(new KafkaConsumer(configs)).toEqualTypeOf<KafkaConsumer<Buffer, Buffer>>();
  const asInterface: Consumer = consumer;
  expectTypeOf(asInterface).toEqualTypeOf<Consumer<Buffer, Buffer>>();
  // The deserializers bind the consumer's type arguments: as arguments, through
  // the serde config keys, and through create()'s functions, which may return
  // a Promise; a null or omitted one binds Buffer.
  expectTypeOf(
    new KafkaConsumer({ configs, keyDeserializer: new StringDeserializer(), valueDeserializer: new LongDeserializer() }),
  ).toEqualTypeOf<KafkaConsumer<string, bigint>>();
  expectTypeOf(new KafkaConsumer({ configs, keyDeserializer: null, valueDeserializer: new IntegerDeserializer() })).toEqualTypeOf<
    KafkaConsumer<Buffer, number>
  >();
  expectTypeOf(new KafkaConsumer({ ...configs, 'key.deserializer': () => new StringDeserializer() })).toEqualTypeOf<
    KafkaConsumer<string, Buffer>
  >();
  expectTypeOf(new KafkaConsumer({ ...configs, 'value.deserializer': () => new VoidDeserializer() })).toEqualTypeOf<
    KafkaConsumer<Buffer, null>
  >();
  expectTypeOf(
    KafkaConsumer.create({
      ...configs,
      'key.deserializer': async () => new StringDeserializer(),
      'value.deserializer': () => new LongDeserializer(),
    }),
  ).toEqualTypeOf<Promise<KafkaConsumer<string, bigint>>>();
  expectTypeOf(KafkaConsumer.create({ configs })).toEqualTypeOf<Promise<KafkaConsumer<Buffer, Buffer>>>();
  const orderDeserializer: Deserializer<Order> = {
    // A deserializer may return a Promise, which poll() awaits.
    deserialize: async ({ topic, headers, data }) => {
      expectTypeOf(topic).toEqualTypeOf<string>();
      expectTypeOf(headers).toEqualTypeOf<Headers>();
      expectTypeOf(data).toEqualTypeOf<Buffer>();
      return Promise.resolve({ id: data.length });
    },
  };
  const typed = new KafkaConsumer({ configs, keyDeserializer: new StringDeserializer(), valueDeserializer: orderDeserializer });
  const polled = await typed.poll(0);
  for (const record of polled) {
    expectTypeOf(record.key).toEqualTypeOf<string | null>();
    expectTypeOf(record.value).toEqualTypeOf<Order | null>();
  }
  await typed.close();
  // @ts-expect-error a class where an instance belongs (did you forget `new`?)
  void new KafkaConsumer({ configs, keyDeserializer: StringDeserializer, valueDeserializer: null });
  // @ts-expect-error Java's forms take both deserializers or neither
  void new KafkaConsumer({ configs, keyDeserializer: new StringDeserializer() });
  // @ts-expect-error a class in a serde config key: the key takes the function that builds one
  void new KafkaConsumer({ ...configs, 'key.deserializer': StringDeserializer });
  // @ts-expect-error a serializer is no deserializer
  void new KafkaConsumer({ configs, keyDeserializer: new StringSerializer(), valueDeserializer: null });
  // @ts-expect-error a Promise of the consumer has no poll(): await it
  void KafkaConsumer.create({ configs }).poll(0);
  await consumer.subscribe({ topics: ['t'] });
  await consumer.subscribe(['t']);
  await consumer.subscribe({ pattern: new SubscriptionPattern({ pattern: 't.*' }) });
  await consumer.subscribe(new SubscriptionPattern({ pattern: 't.*' }));
  // @ts-expect-error a RegExp is no pattern
  await consumer.subscribe({ pattern: /t.*/ });
  // The listener forms, a listener without onPartitionsLost included.
  await consumer.subscribe({ topics: ['t'], callback: listener });
  await consumer.subscribe({ pattern: new SubscriptionPattern({ pattern: 't.*' }), callback: listener });
  await consumer.subscribe({ topics: ['t'], callback: { onPartitionsRevoked: () => undefined, onPartitionsAssigned: () => undefined } });
  await consumer.subscribe({
    topics: ['t'],
    callback: { onPartitionsRevoked: () => undefined, onPartitionsAssigned: () => undefined, onPartitionsLost: async () => undefined },
  });
  // @ts-expect-error a null listener: Java's is non-null
  await consumer.subscribe({ topics: ['t'], callback: null });
  // @ts-expect-error a null listener: Java's is non-null
  await consumer.subscribe({ pattern: new SubscriptionPattern({ pattern: 't.*' }), callback: null });
  // @ts-expect-error a listener is no bare second argument
  await consumer.subscribe(['t'], listener);
  // @ts-expect-error topics and pattern are two forms
  await consumer.subscribe({ topics: ['t'], pattern: new SubscriptionPattern({ pattern: 't.*' }) });
  const tp = new TopicPartition({ topic: 't', partition: 0 });
  await consumer.assign({ partitions: [tp] });
  await consumer.assign(new Set([tp]));
  await consumer.pause({ partitions: [tp] });
  await consumer.resume([tp]);
  expectTypeOf(consumer.assignment()).toEqualTypeOf<TopicPartitionSet>();
  expectTypeOf(consumer.paused()).toEqualTypeOf<TopicPartitionSet>();
  expectTypeOf(consumer.subscription()).toEqualTypeOf<Set<string>>();
  // The commits: four commitSync forms and three commitAsync forms.
  const offsets = new TopicPartitionMap<OffsetAndMetadata>([[tp, new OffsetAndMetadata(5)]]);
  expectTypeOf(consumer.commitSync()).toEqualTypeOf<Promise<void>>();
  await consumer.commitSync({ timeout: 100 });
  await consumer.commitSync(100);
  await consumer.commitSync({ offsets });
  await consumer.commitSync(offsets);
  await consumer.commitSync({ offsets, timeout: 100 });
  // @ts-expect-error a Map keyed by TopicPartition is no TopicPartitionMap
  await consumer.commitSync({ offsets: new Map([[tp, new OffsetAndMetadata(5)]]) });
  expectTypeOf(consumer.commitAsync()).toEqualTypeOf<Promise<void>>();
  await consumer.commitAsync({ callback: commitCallback });
  await consumer.commitAsync(commitCallback);
  await consumer.commitAsync({ offsets, callback: commitCallback });
  // A callback may return a Promise, and its offsets may be null.
  await consumer.commitAsync({ callback: async ({ offsets: done }) => void done?.size });
  // Java's commitAsync() is commitAsync(null).
  await consumer.commitAsync({ callback: null });
  await consumer.commitAsync(null);
  // @ts-expect-error the FFI refuses a null callback with offsets
  await consumer.commitAsync({ offsets, callback: null });
  // @ts-expect-error offsets on their own: Java has no commitAsync(Map)
  await consumer.commitAsync({ offsets });
  // The seeks and the position.
  await consumer.seek({ partition: tp, offset: 5 });
  await consumer.seek({ partition: tp, offset: 5n });
  await consumer.seek({ partition: tp, offsetAndMetadata: new OffsetAndMetadata(5) });
  // @ts-expect-error the two seek forms at once
  await consumer.seek({ partition: tp, offset: 5, offsetAndMetadata: new OffsetAndMetadata(5) });
  await consumer.seekToBeginning({ partitions: [tp] });
  await consumer.seekToEnd([tp]);
  expectTypeOf(await consumer.position({ partition: tp })).toEqualTypeOf<bigint>();
  expectTypeOf(await consumer.position(tp)).toEqualTypeOf<bigint>();
  expectTypeOf(await consumer.position({ partition: tp, timeout: 100 })).toEqualTypeOf<bigint>();
  const committed = await consumer.committed({ partitions: [tp] });
  expectTypeOf(committed).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata | null>>();
  expectTypeOf(committed.get(tp)).toEqualTypeOf<OffsetAndMetadata | null>();
  expectTypeOf(await consumer.committed({ partitions: new Set([tp]), timeout: 100 })).toEqualTypeOf<
    TopicPartitionMap<OffsetAndMetadata | null>
  >();
  expectTypeOf(await consumer.currentLag({ topicPartition: tp })).toEqualTypeOf<bigint | null>();
  expectTypeOf(await consumer.currentLag(tp)).toEqualTypeOf<bigint | null>();
  expectTypeOf(consumer.groupMetadata()).toEqualTypeOf<ConsumerGroupMetadata>();
  // The offset and metadata queries.
  expectTypeOf(await consumer.partitionsFor({ topic: 't' })).toEqualTypeOf<PartitionInfo[]>();
  expectTypeOf(await consumer.partitionsFor('t')).toEqualTypeOf<PartitionInfo[]>();
  expectTypeOf(await consumer.partitionsFor({ topic: 't', timeout: 100 })).toEqualTypeOf<PartitionInfo[]>();
  expectTypeOf(await consumer.listTopics()).toEqualTypeOf<Map<string, PartitionInfo[]>>();
  expectTypeOf(await consumer.listTopics({ timeout: 100 })).toEqualTypeOf<Map<string, PartitionInfo[]>>();
  expectTypeOf(await consumer.listTopics(100)).toEqualTypeOf<Map<string, PartitionInfo[]>>();
  const times = new TopicPartitionMap<bigint | number>([[tp, 1700000000000n]]);
  const found = await consumer.offsetsForTimes({ timestampsToSearch: times });
  expectTypeOf(found).toEqualTypeOf<TopicPartitionMap<OffsetAndTimestamp | null>>();
  expectTypeOf(await consumer.offsetsForTimes(times)).toEqualTypeOf<TopicPartitionMap<OffsetAndTimestamp | null>>();
  await consumer.offsetsForTimes({ timestampsToSearch: times, timeout: 100 });
  // @ts-expect-error a Map keyed by TopicPartition is no TopicPartitionMap
  await consumer.offsetsForTimes({ timestampsToSearch: new Map([[tp, 0n]]) });
  expectTypeOf(await consumer.beginningOffsets({ partitions: [tp] })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await consumer.beginningOffsets([tp])).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await consumer.endOffsets({ partitions: [tp], timeout: 100 })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await consumer.endOffsets(new Set([tp]))).toEqualTypeOf<TopicPartitionMap<bigint>>();
  const records = await consumer.poll({ timeout: 100 });
  expectTypeOf(records).toEqualTypeOf<ConsumerRecords<Buffer, Buffer>>();
  expectTypeOf(await consumer.poll(100)).toEqualTypeOf<ConsumerRecords<Buffer, Buffer>>();
  for (const record of records) {
    expectTypeOf(record.key).toEqualTypeOf<Buffer | null>();
    expectTypeOf(record.value).toEqualTypeOf<Buffer | null>();
    expectTypeOf(record.offset).toEqualTypeOf<bigint>();
  }
  // @ts-expect-error poll's timeout is required
  await consumer.poll();
  expectTypeOf(consumer.metrics()).toEqualTypeOf<MetricNameMap<Metric>>();
  expectTypeOf(consumer.wakeup()).toEqualTypeOf<void>();
  await consumer.unsubscribe();
  await consumer.close({ option: CloseOptions.timeout({ timeout: 0 }) });
  await consumer.close(CloseOptions.timeout({ timeout: 0 }));
  await consumer.close();
  // `await using` closes it: KafkaConsumer is AsyncDisposable.
  expectTypeOf(consumer[Symbol.asyncDispose]()).toEqualTypeOf<Promise<void>>();
  {
    await using disposable = new KafkaConsumer({ configs });
    await disposable.subscribe(['t']);
  }
}
void consumerUsage;

// MockConsumer: Java's MockConsumer, over the FFI's mock. It takes no
// deserializers, so its type arguments are written, as Java's are.
async function mockConsumerUsage(): Promise<void> {
  const mock = new MockConsumer<string, number>('earliest');
  expectTypeOf(mock).toEqualTypeOf<MockConsumer<string, number>>();
  void new MockConsumer<string, number>({ offsetResetStrategy: 'by_duration:PT1H' });
  // @ts-expect-error Java has no no-argument constructor
  void new MockConsumer<string, number>();
  // A mock is a Consumer of its types.
  const asConsumer: Consumer<string, number> = mock;
  void asConsumer;
  const tp = new TopicPartition({ topic: 't', partition: 0 });
  await mock.assign([tp]);
  mock.addRecord(new ConsumerRecord({ topic: 't', partition: 0, offset: 0, key: 'k', value: 1 }));
  mock.addRecord({ record: new ConsumerRecord({ topic: 't', partition: 0, offset: 1, key: null, value: null }) });
  // @ts-expect-error a record of another key type
  mock.addRecord(new ConsumerRecord({ topic: 't', partition: 0, offset: 2, key: 3, value: 1 }));
  const records = await mock.poll(0);
  expectTypeOf(records).toEqualTypeOf<ConsumerRecords<string, number>>();
  for (const record of records) {
    expectTypeOf(record.key).toEqualTypeOf<string | null>();
    expectTypeOf(record.value).toEqualTypeOf<number | null>();
  }
  expectTypeOf(mock.rebalance([tp])).toEqualTypeOf<Promise<void>>();
  expectTypeOf(mock.losePartitions({ partitionsLost: [tp] })).toEqualTypeOf<Promise<void>>();
  expectTypeOf(mock.setMaxPollRecords(2n)).toEqualTypeOf<void>();
  mock.setPollException(new KafkaError('x'));
  mock.setOffsetsException({ exception: null });
  // @ts-expect-error only a KafkaError, Java's KafkaException
  mock.setPollException(new Error('x'));
  mock.updateBeginningOffsets(new TopicPartitionMap([[tp, 0n]]));
  mock.updateEndOffsets({ newOffsets: new TopicPartitionMap([[tp, 5]]) });
  mock.updateDurationOffsets(new TopicPartitionMap<bigint | number>());
  mock.updatePartitions({ topic: 't', partitions: [] });
  // @ts-expect-error Java's two parameters go by name
  mock.updatePartitions('t');
  expectTypeOf(mock.closed()).toEqualTypeOf<boolean>();
  expectTypeOf(mock.scheduleNopPollTask()).toEqualTypeOf<void>();
  expectTypeOf(mock.lastPollTimeout()).toEqualTypeOf<number | null>();
  expectTypeOf(mock[Symbol.asyncDispose]()).toEqualTypeOf<Promise<void>>();
  await mock.close();
}
void mockConsumerUsage;

// Every overload signature of the consumer's public API compiles at least
// once: the forms the sections above do not write.
const formsTp = new TopicPartition({ topic: 't', partition: 0 });
// ConsumerRecord: Java's three constructors, each with the null-key, the
// null-value and the null-both signatures that bind never.
expectTypeOf(new ConsumerRecord({ topic: 't', partition: 0, offset: 0, key: null, value: null })).toEqualTypeOf<
  ConsumerRecord<never, never>
>();
const nineFields = {
  topic: 't',
  partition: 0,
  offset: 0n,
  timestamp: 0n,
  timestampType: TimestampType.CREATE_TIME,
  serializedKeySize: -1,
  serializedValueSize: -1,
  headers: new Headers(),
  leaderEpoch: 3,
} as const;
expectTypeOf(new ConsumerRecord({ ...nineFields, key: 'k', value: 1 })).toEqualTypeOf<ConsumerRecord<string, number>>();
expectTypeOf(new ConsumerRecord({ ...nineFields, key: null, value: 1 })).toEqualTypeOf<ConsumerRecord<never, number>>();
expectTypeOf(new ConsumerRecord({ ...nineFields, key: 'k', value: null })).toEqualTypeOf<ConsumerRecord<string, never>>();
expectTypeOf(new ConsumerRecord({ ...nineFields, key: null, value: null })).toEqualTypeOf<ConsumerRecord<never, never>>();
expectTypeOf(new ConsumerRecord({ ...nineFields, key: null, value: 1, deliveryCount: null })).toEqualTypeOf<
  ConsumerRecord<never, number>
>();
expectTypeOf(new ConsumerRecord({ ...nineFields, key: 'k', value: null, deliveryCount: 2 })).toEqualTypeOf<ConsumerRecord<string, never>>();
expectTypeOf(new ConsumerRecord({ ...nineFields, key: null, value: null, deliveryCount: 2 })).toEqualTypeOf<ConsumerRecord<never, never>>();
// @ts-expect-error the nine-field form takes the leader epoch: Java has no form without it
new ConsumerRecord({ ...nineFields, leaderEpoch: undefined, key: 'k', value: 1 });
expectTypeOf(ConsumerRecord.NO_TIMESTAMP).toEqualTypeOf<bigint>();
expectTypeOf(ConsumerRecord.NULL_SIZE).toEqualTypeOf<number>();
expectTypeOf(shortRecord.toString()).toEqualTypeOf<string>();
expectTypeOf(shortRecord.toJSON().offset).toEqualTypeOf<string>();
// toJSON() writes a bigint key or value, a Java long, as a decimal string,
// and keeps any other.
const longConsumerRecord = new ConsumerRecord({ topic: 't', partition: 0, offset: 0, key: 1n, value: 'v' });
expectTypeOf(longConsumerRecord.toJSON().key).toEqualTypeOf<string | null>();
expectTypeOf(longConsumerRecord.toJSON().value).toEqualTypeOf<string | null>();
expectTypeOf(shortRecord.toJSON().value).toEqualTypeOf<number | null>();
// ConsumerRecords: records() by partition and by topic, bare and by name.
expectTypeOf(records.records(formsTp)).toEqualTypeOf<Array<ConsumerRecord<string, number>>>();
expectTypeOf(records.records({ topic: 't' })).toEqualTypeOf<Array<ConsumerRecord<string, number>>>();
expectTypeOf(records.count()).toEqualTypeOf<number>();
expectTypeOf(records.isEmpty()).toEqualTypeOf<boolean>();
expectTypeOf(ConsumerRecords.EMPTY).toEqualTypeOf<ConsumerRecords<never, never>>();
// @ts-expect-error records() takes one form at a time
records.records({ topic: 't', partition: formsTp });
// @ts-expect-error count() only reads
records.count(1);
// OffsetAndMetadata and OffsetAndTimestamp: every constructor and equals form.
const withEpoch = new OffsetAndMetadata({ offset: 5n, leaderEpoch: 1, metadata: 'm' });
const withMetadata = new OffsetAndMetadata({ offset: 5, metadata: null });
expectTypeOf(withEpoch.leaderEpoch).toEqualTypeOf<number | null>();
expectTypeOf(withMetadata.equals({ o: withEpoch })).toEqualTypeOf<boolean>();
expectTypeOf(withMetadata.equals(withEpoch)).toEqualTypeOf<boolean>();
expectTypeOf(withMetadata.hashCode()).toEqualTypeOf<number>();
// @ts-expect-error a leader epoch needs the metadata: Java's three-parameter form
new OffsetAndMetadata({ offset: 5n, leaderEpoch: 1 });
const found = new OffsetAndTimestamp({ offset: 1n, timestamp: 2n, leaderEpoch: null });
expectTypeOf(found.offset()).toEqualTypeOf<bigint>();
expectTypeOf(found.timestamp()).toEqualTypeOf<bigint>();
expectTypeOf(found.equals(found)).toEqualTypeOf<boolean>();
expectTypeOf(found.equals({ o: null })).toEqualTypeOf<boolean>();
// SubscriptionPattern, both constructors and equals forms.
const bare = new SubscriptionPattern('t.*');
expectTypeOf(bare.equals(new SubscriptionPattern({ pattern: 't.*' }))).toEqualTypeOf<boolean>();
expectTypeOf(bare.equals({ obj: bare })).toEqualTypeOf<boolean>();
// @ts-expect-error a RegExp is no pattern: SubscriptionPattern takes RE2/J text
new SubscriptionPattern(/t.*/);
// CloseOptions: the static factories and the with* setters, bare and by name.
expectTypeOf(CloseOptions.timeout(1000)).toEqualTypeOf<CloseOptions>();
expectTypeOf(CloseOptions.timeout(null)).toEqualTypeOf<CloseOptions>();
expectTypeOf(CloseOptions.groupMembershipOperation(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP)).toEqualTypeOf<CloseOptions>();
expectTypeOf(
  CloseOptions.groupMembershipOperation({ operation: CloseOptions.GroupMembershipOperation.LEAVE_GROUP }),
).toEqualTypeOf<CloseOptions>();
expectTypeOf(new CloseOptions().withTimeout(5000).withTimeout({ timeout: null })).toEqualTypeOf<CloseOptions>();
expectTypeOf(new CloseOptions().withGroupMembershipOperation(CloseOptions.GroupMembershipOperation.DEFAULT)).toEqualTypeOf<CloseOptions>();
expectTypeOf(CloseOptions.GroupMembershipOperation.values()).toEqualTypeOf<CloseOptions.GroupMembershipOperation[]>();
expectTypeOf(CloseOptions.GroupMembershipOperation.valueOf('DEFAULT')).toEqualTypeOf<CloseOptions.GroupMembershipOperation>();
expectTypeOf(CloseOptions.GroupMembershipOperation.valueOf({ name: 'DEFAULT' })).toEqualTypeOf<CloseOptions.GroupMembershipOperation>();
expectTypeOf(CloseOptions.GroupMembershipOperation.DEFAULT.ordinal()).toEqualTypeOf<number>();
// @ts-expect-error the getter only reads; the setter is withTimeout
closeOptions.timeout(5000);
// GroupProtocol, the enum: each static form.
expectTypeOf(GroupProtocol.of('classic')).toEqualTypeOf<GroupProtocol>();
expectTypeOf(GroupProtocol.valueOf('CONSUMER')).toEqualTypeOf<GroupProtocol>();
expectTypeOf(GroupProtocol.valueOf({ name: 'CLASSIC' })).toEqualTypeOf<GroupProtocol>();
expectTypeOf(GroupProtocol.values()).toEqualTypeOf<GroupProtocol[]>();
expectTypeOf(GroupProtocol.CONSUMER.name()).toEqualTypeOf<string>();
expectTypeOf(GroupProtocol.CONSUMER.toJSON()).toEqualTypeOf<string>();
// ConsumerGroupMetadata's readers, from a consumer.
function groupMetadataReaders(metadata: ConsumerGroupMetadata): void {
  expectTypeOf(metadata.groupId()).toEqualTypeOf<string>();
  expectTypeOf(metadata.generationId()).toEqualTypeOf<number>();
  expectTypeOf(metadata.memberId()).toEqualTypeOf<string>();
  expectTypeOf(metadata.groupInstanceId()).toEqualTypeOf<string | null>();
  expectTypeOf(metadata.equals(metadata)).toEqualTypeOf<boolean>();
  expectTypeOf(metadata.equals({ o: null })).toEqualTypeOf<boolean>();
  expectTypeOf(metadata.hashCode()).toEqualTypeOf<number>();
}
void groupMetadataReaders;
// The value classes' Object and JSON methods, and the enums' readers.
function valueClassMethods(metadata: ConsumerGroupMetadata): void {
  expectTypeOf(withEpoch.toString()).toEqualTypeOf<string>();
  expectTypeOf(withEpoch.toJSON().offset).toEqualTypeOf<string>();
  expectTypeOf(found.toString()).toEqualTypeOf<string>();
  expectTypeOf(found.hashCode()).toEqualTypeOf<number>();
  expectTypeOf(found.toJSON().timestamp).toEqualTypeOf<string>();
  expectTypeOf(bare.toString()).toEqualTypeOf<string>();
  expectTypeOf(bare.hashCode()).toEqualTypeOf<number>();
  expectTypeOf(bare.toJSON().pattern).toEqualTypeOf<string | null>();
  expectTypeOf(metadata.toString()).toEqualTypeOf<string>();
  expectTypeOf(metadata.toJSON().groupId).toEqualTypeOf<string>();
  expectTypeOf(GroupProtocol.CLASSIC.toString()).toEqualTypeOf<string>();
  expectTypeOf(GroupProtocol.CLASSIC.ordinal()).toEqualTypeOf<number>();
  expectTypeOf(CloseOptions.GroupMembershipOperation.LEAVE_GROUP.name()).toEqualTypeOf<string>();
  expectTypeOf(CloseOptions.GroupMembershipOperation.LEAVE_GROUP.toString()).toEqualTypeOf<string>();
  expectTypeOf(CloseOptions.GroupMembershipOperation.LEAVE_GROUP.toJSON()).toEqualTypeOf<string>();
}
void valueClassMethods;
// The consumer's errors with no form above: each constructor form.
import { CommitFailedError, InvalidOffsetError, RetriableCommitFailedError } from '@confluentinc/kafka-javascript/consumer';
void new CommitFailedError();
void new CommitFailedError('m');
void new CommitFailedError({ message: null });
void new RetriableCommitFailedError(new Error('cause'));
void new RetriableCommitFailedError({ cause: null });
void new RetriableCommitFailedError('m');
void new RetriableCommitFailedError({ message: 'm' });
void new RetriableCommitFailedError({ message: 'm', cause: new Error('cause') });
expectTypeOf(new NoOffsetForPartitionError({ partition: formsTp })).toMatchTypeOf<InvalidOffsetError>();
// @ts-expect-error InvalidOffsetError is abstract, as Java's InvalidOffsetException is
void new InvalidOffsetError('m');

// Every form of the Consumer interface, on a Consumer-typed receiver: the
// interface's own signatures. Each class's are below, called on the class.
async function everyConsumerForm(consumer: Consumer<string, number>): Promise<void> {
  const tp = formsTp;
  const offsets = new TopicPartitionMap<OffsetAndMetadata>([[tp, new OffsetAndMetadata(1)]]);
  const times = new TopicPartitionMap<bigint | number>([[tp, 0]]);
  const listener: ConsumerRebalanceListener = { onPartitionsRevoked() {}, onPartitionsAssigned() {} };
  const pattern = new SubscriptionPattern('t.*');
  await consumer.subscribe({ topics: ['t'] });
  await consumer.subscribe(new Set(['t']));
  await consumer.subscribe({ topics: ['t'], callback: listener });
  await consumer.subscribe({ pattern, callback: listener });
  await consumer.subscribe({ pattern });
  await consumer.subscribe(pattern);
  await consumer.assign({ partitions: [tp] });
  await consumer.assign([tp]);
  expectTypeOf(await consumer.poll({ timeout: 0 })).toEqualTypeOf<ConsumerRecords<string, number>>();
  expectTypeOf(await consumer.poll(0)).toEqualTypeOf<ConsumerRecords<string, number>>();
  await consumer.commitSync();
  await consumer.commitSync({ timeout: 1 });
  await consumer.commitSync(1);
  await consumer.commitSync({ offsets });
  await consumer.commitSync(offsets);
  await consumer.commitSync({ offsets, timeout: 1 });
  await consumer.commitAsync();
  await consumer.commitAsync({ callback: null });
  await consumer.commitAsync(() => undefined);
  await consumer.commitAsync({ offsets, callback: () => undefined });
  await consumer.seek({ partition: tp, offset: 0 });
  await consumer.seek({ partition: tp, offsetAndMetadata: new OffsetAndMetadata(0) });
  await consumer.seekToBeginning({ partitions: [tp] });
  await consumer.seekToBeginning([tp]);
  await consumer.seekToEnd({ partitions: [tp] });
  await consumer.seekToEnd([tp]);
  expectTypeOf(await consumer.position({ partition: tp })).toEqualTypeOf<bigint>();
  expectTypeOf(await consumer.position(tp)).toEqualTypeOf<bigint>();
  expectTypeOf(await consumer.position({ partition: tp, timeout: 1 })).toEqualTypeOf<bigint>();
  await consumer.committed({ partitions: [tp] });
  expectTypeOf(await consumer.committed([tp])).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata | null>>();
  await consumer.committed({ partitions: [tp], timeout: 1 });
  expectTypeOf(consumer.metrics()).toEqualTypeOf<MetricNameMap<Metric>>();
  await consumer.partitionsFor({ topic: 't' });
  await consumer.partitionsFor('t');
  await consumer.partitionsFor({ topic: 't', timeout: 1 });
  await consumer.listTopics();
  await consumer.listTopics({ timeout: 1 });
  await consumer.listTopics(1);
  expectTypeOf(consumer.paused()).toEqualTypeOf<TopicPartitionSet>();
  await consumer.pause({ partitions: [tp] });
  await consumer.pause([tp]);
  await consumer.resume({ partitions: [tp] });
  await consumer.resume([tp]);
  await consumer.offsetsForTimes({ timestampsToSearch: times });
  await consumer.offsetsForTimes(times);
  await consumer.offsetsForTimes({ timestampsToSearch: times, timeout: 1 });
  await consumer.beginningOffsets({ partitions: [tp] });
  await consumer.beginningOffsets([tp]);
  await consumer.beginningOffsets({ partitions: [tp], timeout: 1 });
  await consumer.endOffsets({ partitions: [tp] });
  await consumer.endOffsets([tp]);
  await consumer.endOffsets({ partitions: [tp], timeout: 1 });
  expectTypeOf(await consumer.currentLag({ topicPartition: tp })).toEqualTypeOf<bigint | null>();
  expectTypeOf(await consumer.currentLag(tp)).toEqualTypeOf<bigint | null>();
  expectTypeOf(consumer.groupMetadata()).toEqualTypeOf<ConsumerGroupMetadata>();
  expectTypeOf(consumer.assignment()).toEqualTypeOf<TopicPartitionSet>();
  expectTypeOf(consumer.subscription()).toEqualTypeOf<Set<string>>();
  consumer.wakeup();
  await consumer.unsubscribe();
  await consumer.close();
  await consumer.close({ option: new CloseOptions() });
  await consumer.close(new CloseOptions());
  await consumer[Symbol.asyncDispose]();
  // @ts-expect-error a Map keyed by TopicPartition is no TopicPartitionMap
  await consumer.commitSync(new Map([[tp, new OffsetAndMetadata(1)]]));
  // @ts-expect-error a string is no iterable of partitions
  await consumer.pause('t');
  // @ts-expect-error close() takes a CloseOptions, not a timeout
  await consumer.close(1000);
}
void everyConsumerForm;

// Every Consumer form called on each class itself, so that each class's own
// overload signatures compile: an iterable that is no array where one is taken.
async function everyKafkaConsumerForm(c: KafkaConsumer<string, number>): Promise<void> {
  const tp = formsTp;
  const tps = new Set([tp]);
  const offsets = new TopicPartitionMap<OffsetAndMetadata>([[tp, new OffsetAndMetadata(1)]]);
  const times = new TopicPartitionMap<bigint | number>([[tp, 0]]);
  const listener: ConsumerRebalanceListener = { onPartitionsRevoked() {}, onPartitionsAssigned() {} };
  const pattern = new SubscriptionPattern('t.*');
  expectTypeOf(c.assignment()).toEqualTypeOf<TopicPartitionSet>();
  expectTypeOf(c.subscription()).toEqualTypeOf<Set<string>>();
  await c.subscribe({ topics: new Set(['t']) });
  await c.subscribe(new Set(['t']));
  await c.subscribe({ topics: ['t'], callback: listener });
  await c.subscribe({ pattern, callback: listener });
  await c.subscribe({ pattern });
  await c.subscribe(pattern);
  await c.assign({ partitions: tps });
  await c.assign(tps);
  await c.unsubscribe();
  expectTypeOf(await c.poll({ timeout: 0 })).toEqualTypeOf<ConsumerRecords<string, number>>();
  expectTypeOf(await c.poll(0)).toEqualTypeOf<ConsumerRecords<string, number>>();
  await c.commitSync();
  await c.commitSync({ timeout: 1 });
  await c.commitSync(1);
  await c.commitSync({ offsets });
  await c.commitSync(offsets);
  await c.commitSync({ offsets, timeout: 1 });
  await c.commitAsync();
  await c.commitAsync({ callback: null });
  await c.commitAsync(() => undefined);
  await c.commitAsync({ offsets, callback: () => undefined });
  await c.seek({ partition: tp, offset: 0 });
  await c.seek({ partition: tp, offsetAndMetadata: new OffsetAndMetadata(0) });
  await c.seekToBeginning({ partitions: tps });
  await c.seekToBeginning(tps);
  await c.seekToEnd({ partitions: tps });
  await c.seekToEnd(tps);
  expectTypeOf(await c.position({ partition: tp })).toEqualTypeOf<bigint>();
  expectTypeOf(await c.position(tp)).toEqualTypeOf<bigint>();
  expectTypeOf(await c.position({ partition: tp, timeout: 1 })).toEqualTypeOf<bigint>();
  expectTypeOf(await c.committed({ partitions: tps })).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata | null>>();
  expectTypeOf(await c.committed(tps)).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata | null>>();
  expectTypeOf(await c.committed({ partitions: tps, timeout: 1 })).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata | null>>();
  expectTypeOf(c.metrics()).toEqualTypeOf<MetricNameMap<Metric>>();
  expectTypeOf(await c.partitionsFor({ topic: 't' })).toEqualTypeOf<PartitionInfo[]>();
  expectTypeOf(await c.partitionsFor('t')).toEqualTypeOf<PartitionInfo[]>();
  expectTypeOf(await c.partitionsFor({ topic: 't', timeout: 1 })).toEqualTypeOf<PartitionInfo[]>();
  expectTypeOf(await c.listTopics()).toEqualTypeOf<Map<string, PartitionInfo[]>>();
  expectTypeOf(await c.listTopics({ timeout: 1 })).toEqualTypeOf<Map<string, PartitionInfo[]>>();
  expectTypeOf(await c.listTopics(1)).toEqualTypeOf<Map<string, PartitionInfo[]>>();
  expectTypeOf(c.paused()).toEqualTypeOf<TopicPartitionSet>();
  await c.pause({ partitions: tps });
  await c.pause(tps);
  await c.resume({ partitions: tps });
  await c.resume(tps);
  expectTypeOf(await c.offsetsForTimes({ timestampsToSearch: times })).toEqualTypeOf<TopicPartitionMap<OffsetAndTimestamp | null>>();
  expectTypeOf(await c.offsetsForTimes(times)).toEqualTypeOf<TopicPartitionMap<OffsetAndTimestamp | null>>();
  expectTypeOf(await c.offsetsForTimes({ timestampsToSearch: times, timeout: 1 })).toEqualTypeOf<
    TopicPartitionMap<OffsetAndTimestamp | null>
  >();
  expectTypeOf(await c.beginningOffsets({ partitions: tps })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.beginningOffsets(tps)).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.beginningOffsets({ partitions: tps, timeout: 1 })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.endOffsets({ partitions: tps })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.endOffsets(tps)).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.endOffsets({ partitions: tps, timeout: 1 })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.currentLag({ topicPartition: tp })).toEqualTypeOf<bigint | null>();
  expectTypeOf(await c.currentLag(tp)).toEqualTypeOf<bigint | null>();
  expectTypeOf(c.groupMetadata()).toEqualTypeOf<ConsumerGroupMetadata>();
  expectTypeOf(c.wakeup()).toEqualTypeOf<void>();
  await c.close();
  await c.close({ option: new CloseOptions() });
  await c.close(new CloseOptions());
  await c[Symbol.asyncDispose]();
}
void everyKafkaConsumerForm;

async function everyMockConsumerForm(c: MockConsumer<string, number>): Promise<void> {
  const tp = formsTp;
  const tps = new Set([tp]);
  const offsets = new TopicPartitionMap<OffsetAndMetadata>([[tp, new OffsetAndMetadata(1)]]);
  const times = new TopicPartitionMap<bigint | number>([[tp, 0]]);
  const listener: ConsumerRebalanceListener = { onPartitionsRevoked() {}, onPartitionsAssigned() {} };
  const pattern = new SubscriptionPattern('t.*');
  expectTypeOf(c.assignment()).toEqualTypeOf<TopicPartitionSet>();
  expectTypeOf(c.subscription()).toEqualTypeOf<Set<string>>();
  await c.subscribe({ topics: new Set(['t']) });
  await c.subscribe(new Set(['t']));
  await c.subscribe({ topics: ['t'], callback: listener });
  await c.subscribe({ pattern, callback: listener });
  await c.subscribe({ pattern });
  await c.subscribe(pattern);
  await c.assign({ partitions: tps });
  await c.assign(tps);
  await c.unsubscribe();
  expectTypeOf(await c.poll({ timeout: 0 })).toEqualTypeOf<ConsumerRecords<string, number>>();
  expectTypeOf(await c.poll(0)).toEqualTypeOf<ConsumerRecords<string, number>>();
  await c.commitSync();
  await c.commitSync({ timeout: 1 });
  await c.commitSync(1);
  await c.commitSync({ offsets });
  await c.commitSync(offsets);
  await c.commitSync({ offsets, timeout: 1 });
  await c.commitAsync();
  await c.commitAsync({ callback: null });
  await c.commitAsync(() => undefined);
  await c.commitAsync({ offsets, callback: () => undefined });
  await c.seek({ partition: tp, offset: 0 });
  await c.seek({ partition: tp, offsetAndMetadata: new OffsetAndMetadata(0) });
  await c.seekToBeginning({ partitions: tps });
  await c.seekToBeginning(tps);
  await c.seekToEnd({ partitions: tps });
  await c.seekToEnd(tps);
  expectTypeOf(await c.position({ partition: tp })).toEqualTypeOf<bigint>();
  expectTypeOf(await c.position(tp)).toEqualTypeOf<bigint>();
  expectTypeOf(await c.position({ partition: tp, timeout: 1 })).toEqualTypeOf<bigint>();
  expectTypeOf(await c.committed({ partitions: tps })).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata | null>>();
  expectTypeOf(await c.committed(tps)).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata | null>>();
  expectTypeOf(await c.committed({ partitions: tps, timeout: 1 })).toEqualTypeOf<TopicPartitionMap<OffsetAndMetadata | null>>();
  expectTypeOf(c.metrics()).toEqualTypeOf<MetricNameMap<Metric>>();
  expectTypeOf(await c.partitionsFor({ topic: 't' })).toEqualTypeOf<PartitionInfo[]>();
  expectTypeOf(await c.partitionsFor('t')).toEqualTypeOf<PartitionInfo[]>();
  expectTypeOf(await c.partitionsFor({ topic: 't', timeout: 1 })).toEqualTypeOf<PartitionInfo[]>();
  expectTypeOf(await c.listTopics()).toEqualTypeOf<Map<string, PartitionInfo[]>>();
  expectTypeOf(await c.listTopics({ timeout: 1 })).toEqualTypeOf<Map<string, PartitionInfo[]>>();
  expectTypeOf(await c.listTopics(1)).toEqualTypeOf<Map<string, PartitionInfo[]>>();
  expectTypeOf(c.paused()).toEqualTypeOf<TopicPartitionSet>();
  await c.pause({ partitions: tps });
  await c.pause(tps);
  await c.resume({ partitions: tps });
  await c.resume(tps);
  expectTypeOf(await c.offsetsForTimes({ timestampsToSearch: times })).toEqualTypeOf<TopicPartitionMap<OffsetAndTimestamp | null>>();
  expectTypeOf(await c.offsetsForTimes(times)).toEqualTypeOf<TopicPartitionMap<OffsetAndTimestamp | null>>();
  expectTypeOf(await c.offsetsForTimes({ timestampsToSearch: times, timeout: 1 })).toEqualTypeOf<
    TopicPartitionMap<OffsetAndTimestamp | null>
  >();
  expectTypeOf(await c.beginningOffsets({ partitions: tps })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.beginningOffsets(tps)).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.beginningOffsets({ partitions: tps, timeout: 1 })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.endOffsets({ partitions: tps })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.endOffsets(tps)).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.endOffsets({ partitions: tps, timeout: 1 })).toEqualTypeOf<TopicPartitionMap<bigint>>();
  expectTypeOf(await c.currentLag({ topicPartition: tp })).toEqualTypeOf<bigint | null>();
  expectTypeOf(await c.currentLag(tp)).toEqualTypeOf<bigint | null>();
  expectTypeOf(c.groupMetadata()).toEqualTypeOf<ConsumerGroupMetadata>();
  expectTypeOf(c.wakeup()).toEqualTypeOf<void>();
  await c.close();
  await c.close({ option: new CloseOptions() });
  await c.close(new CloseOptions());
  await c[Symbol.asyncDispose]();
}
void everyMockConsumerForm;

// The forms of KafkaConsumer and MockConsumer the interface does not have,
// and the two classes passed to it, which checks that each is a Consumer.
async function everyClassForm(): Promise<void> {
  const configs: ConsumerConfigs = { 'bootstrap.servers': 'localhost:9092', 'group.protocol': 'consumer' };
  const created = await KafkaConsumer.create({
    configs,
    keyDeserializer: new StringDeserializer(),
    valueDeserializer: new IntegerDeserializer(),
  });
  expectTypeOf(created).toEqualTypeOf<KafkaConsumer<string, number>>();
  await everyConsumerForm(created);
  const mock = new MockConsumer<string, number>({ offsetResetStrategy: 'earliest' });
  await everyConsumerForm(mock);
  await mock.rebalance({ newAssignment: [formsTp] });
  await mock.losePartitions([formsTp]);
  mock.setMaxPollRecords({ maxPollRecords: 5 });
  mock.setPollException({ exception: null });
  mock.setOffsetsException(null);
  mock.updateBeginningOffsets({ newOffsets: new TopicPartitionMap([[formsTp, 0]]) });
  mock.updateEndOffsets(new TopicPartitionMap([[formsTp, 5n]]));
  mock.updateDurationOffsets({ newOffsets: new TopicPartitionMap<bigint | number>() });
  // @ts-expect-error the mock takes no deserializers: Java's typed mock has none
  void new MockConsumer<string, number>({ offsetResetStrategy: 'earliest', keyDeserializer: new StringDeserializer() });
  // @ts-expect-error a mock has no create(): it takes no serde config keys
  void MockConsumer.create;
}
void everyClassForm;
