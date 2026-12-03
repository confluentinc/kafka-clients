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

// check-type-mapping (scripts/lint/rules/type_mapping.js).

const assert = require('node:assert/strict');

const { TSCONFIG, project, lint, findings } = require('./_project');
const { CLASSES, LIB, javaClass, javaIndex, method, field } = require('./_java_fixture');
const { parseJava } = require('../../scripts/lint/rules/type_mapping');
const { FILES } = require('./_native_fixture');

const RULE = 'check-type-mapping';

/** A Java class with one member of each row of the table, and its translation. */
const TYPED = javaClass('clients.producer.Typed', {
  overloads: [
    method('count', [], { return_type: 'long' }),
    method('ready', [], { return_type: 'Boolean' }),
    method('label', [], { return_type: 'String' }),
    method('key', [], { return_type: 'K' }),
    method('bytes', [], { return_type: 'byte[]' }),
    method('future', [], { return_type: 'Future<Rec>' }),
    method('names', [], { return_type: 'List<String>' }),
    method('modes', [], { return_type: 'Mode[]' }),
    method('wait', ['Duration'], { return_type: 'void', param_names: ['timeout'] }),
    method('fetch', [], { return_type: 'Object' }),
    method('flush', [], { return_type: 'void' }),
    method('pause', ['Duration'], { return_type: 'void', param_names: ['timeout'] }),
    method('pick', ['String'], { return_type: 'void', param_names: ['x'] }),
    method('pick', ['int'], { return_type: 'void', param_names: ['x'] }),
    method('widget', [], { return_type: 'Widget' }),
    method('seek', ['long'], { return_type: 'void', param_names: ['offset'] }),
  ],
  fields: [field('ON', { type: 'Mode' })],
});
const PAUSE =
  "  pause(timeout: number | { readonly [Symbol.toStringTag]: 'Temporal.Duration'; total(options: { unit: 'millisecond' }): number }): void { void timeout; }";
const TYPED_TS = `import { Rec } from './rec';
import { Mode } from './mode';
import { KafkaFuture } from '../common/kafka_future';
declare class Buffer extends Uint8Array {}
export class Typed<K = never> {
  static readonly ON: Mode = Mode.ON;
  get count(): bigint { return 1n; }
  get ready(): boolean | null { return null; }
  get label(): string { return ''; }
  get key(): K | null { return null; }
  get bytes(): Buffer { return new Uint8Array() as Buffer; }
  future(): KafkaFuture<Rec> { return KafkaFuture.of(); }
  names(): string[] { return []; }
  modes(): readonly Mode[] { return []; }
  wait(timeout: number): void { void timeout; }
  fetch(): unknown { return null; }
  flush(): void {}
${PAUSE}
  pick(options: { x: string | number }): void { void options; }
  seek(offset: bigint | number): void { void offset; }
}
`;
const FUTURE_TS =
  'export class KafkaFuture<T> {\n  private constructor(private readonly v: T) {}\n' +
  '  static of<T>(): KafkaFuture<T> { return null as unknown as KafkaFuture<T>; }\n' +
  '  get(): Promise<T> { return Promise.resolve(this.v); }\n}\n';
const classes = [
  ...CLASSES,
  TYPED,
  javaClass('common.KafkaFuture', { abstract: true, overloads: [method('get', [], { return_type: 'T' })] }),
];
const fixture = (files = {}) =>
  project({
    'tsconfig.json': TSCONFIG,
    'java-index.json': javaIndex(classes),
    ...FILES,
    ...LIB,
    'src/producer/typed.ts': TYPED_TS,
    'src/common/kafka_future.ts': FUTURE_TS,
    ...files,
  });

test('parseJava reads a Java type as written', () => {
  assert.deepEqual(parseJava('Map<String, ? extends List<T>>[]'), {
    name: 'Map',
    args: [
      { name: 'String', args: [], dims: 0 },
      { name: 'List', args: [{ name: 'T', args: [], dims: 0 }], dims: 0 },
    ],
    dims: 1,
  });
  assert.deepEqual(parseJava('java.util.Optional<Long>'), { name: 'Optional', args: [{ name: 'Long', args: [], dims: 0 }], dims: 0 });
});

test('every row of the table maps: numbers, booleans, strings, a type variable, KafkaFuture, arrays, Duration, void and Promise', () => {
  const r = lint(fixture(), [RULE]);
  assert.equal(r.status, 0, r.text);
});

test('Java byte[] is bytes only: a string, or bytes or a string, is a type-mismatch; the client returns a Buffer', () => {
  for (const [t, shown] of [
    ['string', 'string'],
    ['Buffer | string', 'string | Buffer'],
    // Returned (a return, a field), byte[] is a Buffer, not any Uint8Array.
    ['Uint8Array', 'Uint8Array<ArrayBufferLike>'],
  ]) {
    const r = lint(fixture({ 'src/producer/typed.ts': TYPED_TS.replace('get bytes(): Buffer {', `get bytes(): ${t} {`) }), [RULE]);
    assert.deepEqual(findings(r), [`Typed.bytes: type: Java byte[] is not TypeScript ${shown}`]);
  }
});

test("Java's long is a bigint returned, and a bigint or a number taken", () => {
  for (const [from, to, finding] of [
    ['get count(): bigint { return 1n; }', 'get count(): number { return 1; }', 'Typed.count: type: Java long is not TypeScript number'],
    [
      'get count(): bigint { return 1n; }',
      'get count(): bigint | number { return 1; }',
      'Typed.count: type: Java long is not TypeScript number | bigint',
    ],
    ['seek(offset: bigint | number)', 'seek(offset: number)', 'Typed.seek: parameter offset: Java long is not TypeScript number'],
    ['seek(offset: bigint | number)', 'seek(offset: bigint)', 'Typed.seek: parameter offset: Java long is not TypeScript bigint'],
  ]) {
    const r = lint(fixture({ 'src/producer/typed.ts': TYPED_TS.replace(from, to) }), [RULE]);
    assert.deepEqual(findings(r), [finding], to);
  }
});

test('a type off the table is a type-mismatch; a Java type with no row is unmapped', () => {
  const r = lint(
    fixture({
      'src/producer/typed.ts': TYPED_TS.replace('get count(): bigint { return 1n; }', 'get count(): string { return ""; }')
        .replace('future(): KafkaFuture<Rec>', 'future(): KafkaFuture<string>')
        .replace('wait(timeout: number): void { void timeout; }', 'wait(timeout: string): void { void timeout; }')
        .replace('flush(): void {}', 'widget(): unknown { return null; }\n  flush(): Promise<void> { return Promise.resolve(); }')
        .replace(PAUSE, '  pause(timeoutMs: number): void { void timeoutMs; }')
        .replace('pick(options: { x: string | number })', 'pick(options: { x: string })'),
    }),
    [RULE],
  );
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), [
    'Typed.count: type: Java long is not TypeScript string',
    'Typed.future: return: Java Future<Rec> is not TypeScript KafkaFuture<string>',
    'Typed.wait: parameter timeout: Java Duration is not TypeScript string',
    'Typed.widget: return: Java Widget has no row in the table (TypeScript unknown)',
    'Typed.flush: return: Java void is not TypeScript Promise<void>',
    "Typed.pause: parameter timeoutMs: it translates Java's Duration timeout, so it is named timeout",
    'Typed.pick: option x: Java String | int is not TypeScript string',
  ]);
});

test('a Duration is a number of milliseconds or a Temporal.Duration, nothing else', () => {
  const pause = (/** @type {string} */ type) => TYPED_TS.replace(PAUSE, `  pause(timeout: ${type}): void { void timeout; }`);
  // A Temporal.Duration alone, without a number, is not Java's Duration as the client takes it.
  let r = lint(fixture({ 'src/producer/typed.ts': pause('{ total(options: { unit: "millisecond" }): number }') }), [RULE]);
  assert.deepEqual(findings(r), [
    'Typed.pause: parameter timeout: Java Duration is not TypeScript { total(options: { unit: "millisecond"; }): number; }',
  ]);
  r = lint(fixture({ 'src/producer/typed.ts': pause('number | { other(): void }') }), [RULE]);
  assert.deepEqual(findings(r), ['Typed.pause: parameter timeout: Java Duration is not TypeScript number | { other(): void; }']);
});

test("a bare Duration is named after its own Java form, not after the set's first one-parameter form", () => {
  // MockConsumer declares commitSync(Map offsets) before commitSync(Duration timeout).
  const commit = javaClass('clients.producer.Committer', {
    overloads: [
      method('commit', ['Map<String, Long>'], { return_type: 'void', param_names: ['offsets'] }),
      method('commit', ['Duration'], { return_type: 'void', param_names: ['timeout'] }),
    ],
  });
  const duration = "number | { readonly [Symbol.toStringTag]: 'Temporal.Duration'; total(options: { unit: 'millisecond' }): number }";
  const r = lint(
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...classes, commit]),
      ...FILES,
      ...LIB,
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': FUTURE_TS,
      'src/producer/committer.ts': `export class Committer {
  commit(options: { offsets: Map<string, bigint | number>; timeout?: never }): void;
  commit(offsets: Map<string, bigint | number>): void;
  commit(options: { timeout: ${duration}; offsets?: never }): void;
  commit(timeout: ${duration}): void;
  commit(options: unknown): void { void options; }
}
`,
    }),
    [RULE],
  );
  assert.deepEqual(findings(r), []);
  assert.equal(r.status, 0);
});

test('a union holding the translated class and more is a mismatch', () => {
  const r = lint(
    fixture({ 'src/producer/typed.ts': TYPED_TS.replace('future(): KafkaFuture<Rec>', 'future(): KafkaFuture<Rec | string>') }),
    [RULE],
  );
  assert.deepEqual(findings(r), ['Typed.future: return: Java Future<Rec> is not TypeScript KafkaFuture<string | Rec>']);
});

test("Java's Throwable returned is Error, never unknown", () => {
  const failures = javaClass('clients.producer.Failures', {
    overloads: [method('errors', [], { return_type: 'Collection<Throwable>' })],
  });
  const files = (/** @type {string} */ type) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...classes, failures]),
      ...FILES,
      ...LIB,
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': FUTURE_TS,
      'src/producer/failures.ts': `export class Failures {\n  errors(): ${type} { return []; }\n}\n`,
    });
  let r = lint(files('Error[]'), [RULE]);
  assert.equal(r.status, 0, r.text);
  r = lint(files('unknown[]'), [RULE]);
  assert.deepEqual(findings(r), ['Failures.errors: return: Java Collection<Throwable> is not TypeScript unknown[]']);
});

test("KafkaFuture's rows: CompletionStage, its nested function types, Throwable, a nullable or narrowed T, ? and get(long, TimeUnit)", () => {
  const futureClass = javaClass('common.KafkaFuture', {
    abstract: true,
    overloads: [
      method('get', [], { return_type: 'T' }),
      method('get', ['long', 'TimeUnit'], { return_type: 'T', param_names: ['timeout', 'unit'] }),
      method('toCompletionStage', [], { return_type: 'CompletionStage<T>' }),
      // As the real index has them: the erased type, and the type as written.
      method('thenApply', ['BaseFunction'], {
        param_types: ['BaseFunction<T, R>'],
        return_type: 'KafkaFuture<R>',
        param_names: ['function'],
      }),
      method('whenComplete', ['BiConsumer'], {
        param_types: ['BiConsumer<? super T, ? super Throwable>'],
        return_type: 'KafkaFuture<T>',
        param_names: ['action'],
      }),
      method('getNow', ['T'], { return_type: 'T', param_names: ['valueIfAbsent'] }),
      // A bare form with the type-level check, `...check`, which is no Java parameter.
      method('completedFuture', ['U'], { return_type: 'KafkaFuture<U>', param_names: ['value'], static: true }),
      method('allOf', ['KafkaFuture[]'], {
        param_types: ['KafkaFuture<?>[]'],
        return_type: 'KafkaFuture<Void>',
        param_names: ['futures'],
        static: true,
      }),
    ],
  });
  const DURATION = "number | { readonly [Symbol.toStringTag]: 'Temporal.Duration'; total(options: { unit: 'millisecond' }): number }";
  const ts = (edit = (/** @type {string} */ x) => x) =>
    edit(
      'type BareValue = string | number | null;\n' +
        'type BareCheck<U> = [U] extends [BareValue] ? [] : [never];\n' +
        'export class KafkaFuture<T> {\n  private constructor(private readonly v: T) {}\n' +
        `  get(options?: { timeout?: ${DURATION} }): Promise<T> { void options; return Promise.resolve(this.v); }\n` +
        '  toCompletionStage(): Promise<T> { return Promise.resolve(this.v); }\n' +
        '  thenApply<R>(fn: KafkaFuture.BaseFunction<T, R>): KafkaFuture<R> { void fn; return null as unknown as KafkaFuture<R>; }\n' +
        '  whenComplete(action: KafkaFuture.BiConsumer<T | null, unknown>): KafkaFuture<T> { void action; return this; }\n' +
        '  getNow(valueIfAbsent: Extract<T | null, BareValue>): T | null { return valueIfAbsent; }\n' +
        '  static completedFuture<U>(value: U, ...check: BareCheck<U>): KafkaFuture<U> { void [value, check]; return null as unknown as KafkaFuture<U>; }\n' +
        '  static allOf(futures: ReadonlyArray<KafkaFuture<unknown>>): KafkaFuture<void> { void futures; return null as unknown as KafkaFuture<void>; }\n}\n' +
        'export declare namespace KafkaFuture {\n  export type BaseFunction<A, B> = (a: A) => B;\n  export type BiConsumer<A, B> = (a: A, b: B) => void;\n}\n',
    );
  const files = (/** @type {string} */ source) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...CLASSES, TYPED, futureClass]),
      ...FILES,
      ...LIB,
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': source,
    });
  let r = lint(files(ts()), [RULE]);
  assert.equal(r.status, 0, r.text);
  r = lint(
    files(
      ts((x) =>
        x
          .replace('toCompletionStage(): Promise<T>', 'toCompletionStage(): Promise<string>')
          .replace('fn: KafkaFuture.BaseFunction<T, R>', 'fn: (a: T) => R')
          .replace('BiConsumer<T | null, unknown>', 'BiConsumer<T | null, string>')
          .replace(`timeout?: ${DURATION}`, 'timeout?: string')
          .replace('ReadonlyArray<KafkaFuture<unknown>>', 'ReadonlyArray<string>')
          .replace('Extract<T | null, BareValue>', 'Extract<string | null, BareValue>')
          .replace('completedFuture<U>(value: U,', 'completedFuture<U>(value: U & string,'),
      ),
    ),
    [RULE],
  );
  assert.deepEqual(findings(r), [
    'KafkaFuture.get: option timeout: Java Duration is not TypeScript string | undefined',
    'KafkaFuture.toCompletionStage: return: Java CompletionStage<T> is not TypeScript Promise<string>',
    'KafkaFuture.thenApply: parameter fn: Java BaseFunction<T, R> is not TypeScript (a: T) => R',
    'KafkaFuture.whenComplete: parameter action: Java BiConsumer<T, Throwable> is not TypeScript BiConsumer<T | null, string>',
    'KafkaFuture.getNow: parameter valueIfAbsent: Java T is not TypeScript string | null',
    'KafkaFuture.completedFuture: parameter value: Java U is not TypeScript U & string',
    'KafkaFuture.allOf: parameter futures: Java KafkaFuture<?>[] is not TypeScript readonly string[]',
  ]);
});

test('a Java parameter named check is compared, as any other: only a BareCheck rest parameter is skipped', () => {
  // Java's tags(String[] check) and label(String prefix, String[] check),
  // translated as rest parameters: of the right type they pass, of the wrong
  // one they are a mismatch, whatever the name.
  const cls = (/** @type {string} */ name) =>
    javaClass('clients.producer.Tagged', {
      overloads: [
        method('tags', ['String[]'], { return_type: 'void', param_names: [name] }),
        method('label', ['String', 'String[]'], { return_type: 'void', param_names: ['prefix', name] }),
      ],
    });
  /**
   * @param {string} name
   * @param {string} elem
   */
  const source = (name, elem) =>
    'export class Tagged {\n' +
    `  tags(...${name}: ${elem}[]): void { void ${name}; }\n` +
    `  label(prefix: string, ...${name}: ${elem}[]): void { void [prefix, ${name}]; }\n}\n`;
  /**
   * @param {string} name
   * @param {string} elem
   */
  const files = (name, elem) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...CLASSES, cls(name)]),
      ...FILES,
      ...LIB,
      'src/producer/tagged.ts': source(name, elem),
    });
  for (const name of ['tagNames', 'check']) {
    let r = lint(files(name, 'string'), [RULE]);
    assert.equal(r.status, 0, r.text);
    r = lint(files(name, 'number'), [RULE]);
    assert.deepEqual(findings(r), [
      `Tagged.tags: parameter ${name}: Java String[] is not TypeScript number[]`,
      `Tagged.label: parameter ${name}: Java String[] is not TypeScript number[]`,
    ]);
  }
});

test("an options signature whose keys are exactly some forms' names is checked against those forms only", () => {
  // Java's upsert(String user, String password), upsert(String user, byte[]
  // password) and upsert(String user, byte[] password, byte[] salt), as
  // UserScramCredentialUpsertion's constructors: the salt form's password is
  // bytes only, while the two-key signature takes the union of its two forms.
  const cls = javaClass('clients.producer.Upserting', {
    overloads: [
      method('upsert', ['String', 'String'], { return_type: 'void', param_names: ['user', 'password'] }),
      method('upsert', ['String', 'byte[]'], { return_type: 'void', param_names: ['user', 'password'] }),
      method('upsert', ['String', 'byte[]', 'byte[]'], { return_type: 'void', param_names: ['user', 'password', 'salt'] }),
    ],
  });
  /** @param {string} saltPassword the salt signature's password type */
  const files = (saltPassword) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...CLASSES, cls]),
      ...FILES,
      ...LIB,
      'src/producer/upserting.ts':
        'export class Upserting {\n' +
        '  upsert(options: { user: string; password: string | Uint8Array; salt?: never }): void;\n' +
        `  upsert(options: { user: string; password: ${saltPassword}; salt: Uint8Array }): void;\n` +
        '  upsert(options: unknown): void { void options; }\n}\n',
    });
  let r = lint(files('Uint8Array'), [RULE]);
  assert.equal(r.status, 0, r.text);
  r = lint(files('string | Uint8Array'), [RULE]);
  assert.deepEqual(findings(r), [
    'Upserting.upsert#2: option password: Java byte[] is not TypeScript string | Uint8Array<ArrayBufferLike>',
  ]);
});

test('cannot run without the Java index', () => {
  const r = lint(project({ 'tsconfig.json': TSCONFIG, ...LIB }), [RULE]);
  assert.match(r.err[1], /^❌ check-type-mapping: cannot run, no Java index/);
});

test('nothing mapped fails: 0 items checked', () => {
  const r = lint(
    project({ 'tsconfig.json': TSCONFIG, 'java-index.json': javaIndex(classes), ...FILES, 'src/producer/producer.ts': 'export {};\n' }),
    [RULE],
  );
  assert.ok(r.err.includes('❌ check-type-mapping: 0 item(s) checked; a rule that checks nothing cannot pass'), r.text);
});

test('where Java takes Headers, an Iterable<Header> or a Header[], an element is a Header or a readonly [string, Uint8Array | null] pair', () => {
  const taker = javaClass('clients.producer.Taker', {
    overloads: [
      method('take', ['Iterable'], { param_types: ['Iterable<Header>'], return_type: 'void', param_names: ['headers'] }),
      method('takeArray', ['Header[]'], { param_types: ['Header[]'], return_type: 'void', param_names: ['headers'] }),
      method('takeHeaders', ['Headers'], { param_types: ['Headers'], return_type: 'void', param_names: ['headers'] }),
      method('one', ['Header'], { param_types: ['Header'], return_type: 'void', param_names: ['header'] }),
    ],
  });
  const headers = javaClass('common.header.Headers', { kind: 'interface', supertypes: ['Iterable'], overloads: [] });
  const PAIR = 'readonly [string, Uint8Array | null]';
  const source = (/** @type {Record<string, string>} */ t) =>
    "import type { Header } from '../common/header/header';\n" +
    "import type { Headers } from '../common/header/headers';\n" +
    "import type { OtherHeader, RecordHeader } from '../common/header/record_header';\n" +
    'export class Taker {\n' +
    `  take(headers: Iterable<${t.take ?? `Header | ${PAIR}`}>): void { void headers; }\n` +
    `  takeArray(headers: readonly (${t.takeArray ?? `Header | ${PAIR}`})[]): void { void headers; }\n` +
    `  takeHeaders(headers: ${t.takeHeaders ?? `Headers | Iterable<Header | ${PAIR}>`}): void { void headers; }\n` +
    `  one(header: ${t.one ?? 'Header'}): void { void header; }\n` +
    '}\n';
  const files = (/** @type {Record<string, string>} */ t) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...classes, taker, headers]),
      ...FILES,
      ...LIB,
      'src/common/header/headers.ts': "import type { Header } from './header';\nexport interface Headers extends Iterable<Header> {}\n",
      'src/common/header/record_header.ts':
        "import type { Header } from './header';\n" +
        "export class RecordHeader implements Header {\n  readonly key = '';\n  readonly #value = null;\n  value(): unknown { return this.#value; }\n}\n" +
        "export class OtherHeader implements Header {\n  readonly key = '';\n  readonly #value = null;\n  value(): unknown { return this.#value; }\n}\n",
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': FUTURE_TS,
      'src/producer/taker.ts': source(t),
    });
  let r = lint(files({}), [RULE]);
  assert.equal(r.status, 0, r.text);
  // The JS conventions' type is the pair beside the Header: a Header alone,
  // a pair whose value is a string, a mutable pair, or a pair where Java takes
  // one Header, is a mismatch. TypeScript 5.9 prints Uint8Array as
  // Uint8Array<ArrayBufferLike>.
  r = lint(
    files({
      take: 'Header',
      takeArray: 'Header | readonly [key: string, value: string | null]',
      takeHeaders: 'Headers | Iterable<Header | [string, Uint8Array | null]>',
      one: `Header | ${PAIR}`,
    }),
    [RULE],
  );
  assert.deepEqual(findings(r), [
    'Taker.take: parameter headers: Java Iterable<Header> is not TypeScript Iterable<Header>',
    'Taker.takeArray: parameter headers: Java Header[] is not TypeScript readonly (Header | readonly [key: string, value: string | null])[]',
    'Taker.takeHeaders: parameter headers: Java Headers is not TypeScript Headers | Iterable<Header | [string, Uint8Array<ArrayBufferLike> | null]>',
    'Taker.one: parameter header: Java Header is not TypeScript Header | readonly [string, Uint8Array<ArrayBufferLike> | null]',
  ]);
  // A bare Header may take RecordHeader, a class tsc tells from a plain
  // object (BARE_CLASSES), and no other class.
  r = lint(files({ one: 'RecordHeader' }), [RULE]);
  assert.equal(r.status, 0, r.text);
  r = lint(files({ one: 'OtherHeader' }), [RULE]);
  assert.deepEqual(findings(r), ['Taker.one: parameter header: Java Header is not TypeScript OtherHeader']);
  // Elsewhere than a bare value, a Header stays a Header.
  r = lint(files({ take: 'RecordHeader' }), [RULE]);
  assert.deepEqual(findings(r), ['Taker.take: parameter headers: Java Iterable<Header> is not TypeScript Iterable<RecordHeader>']);
});

test("a serializer's serialize may also return a Promise of the bytes it takes (AWAITED_RETURNS)", () => {
  const serializer = javaClass('common.serialization.Serializer', {
    kind: 'interface',
    overloads: [method('serialize', ['String', 'T'], { return_type: 'byte[]', param_names: ['topic', 'data'] })],
  });
  const source = (/** @type {string} */ returned) =>
    `export interface Serializer<T> {\n  serialize(options: { topic: string; data: T | null }): ${returned};\n}\n`;
  const files = (/** @type {string} */ returned) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...classes, serializer]),
      ...FILES,
      ...LIB,
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': FUTURE_TS,
      'src/common/serialization/serializer.ts': source(returned),
    });
  // Taken from the user: a Uint8Array, as Java's byte[] taken is, or a Promise of one.
  let r = lint(files('Uint8Array | null | Promise<Uint8Array | null>'), [RULE]);
  assert.equal(r.status, 0, r.text);
  r = lint(files('Uint8Array | Promise<string>'), [RULE]);
  assert.equal(r.status, 1, r.text);
  assert.equal(findings(r).length, 1, r.text);
  assert.match(findings(r)[0], /^Serializer\.serialize: return: Java byte\[\] is not TypeScript /);
});

test('a Java array or collection taken is any iterable; one returned is an array, a Set, or the TopicPartition, MetricName, Uuid, ConfigResource, TopicPartitionReplica, AclBinding, AclBindingFilter, ClientQuotaEntity and MemberToRemove collections, a set of Uuid included; a map keyed by strings is a Map of its values; integer keys are a Map of numbers; an OptionalLong is a bigint or null', () => {
  const coll = javaClass('clients.producer.Coll', {
    overloads: [
      method('take', ['Node[]'], { param_types: ['Node[]'], return_type: 'void', param_names: ['nodes'] }),
      method('nodes', [], { return_type: 'Node[]' }),
      method('names', [], { return_type: 'List<String>' }),
      method('tags', [], { return_type: 'Set<String>' }),
      method('parts', [], { return_type: 'Set<TopicPartition>' }),
      method('lags', [], { return_type: 'Map<TopicPartition, Long>' }),
      method('metrics', [], { return_type: 'Map<MetricName, ? extends Metric>' }),
      method('labels', [], { return_type: 'Map<String, String>' }),
      method('label', ['Map'], { param_types: ['Map<String, String>'], return_type: 'void', param_names: ['labels'] }),
      method('topics', [], { return_type: 'Map<String, List<Node>>' }),
      method('byId', [], { return_type: 'Map<Uuid, Long>' }),
      method('byResource', [], { return_type: 'Map<ConfigResource, Long>' }),
      method('byReplica', [], { return_type: 'Map<TopicPartitionReplica, String>' }),
      method('byBinding', [], { return_type: 'Map<AclBinding, KafkaFuture<Void>>' }),
      method('byFilter', [], { return_type: 'Map<AclBindingFilter, String>' }),
      method('byEntity', [], { return_type: 'Map<ClientQuotaEntity, Map<String, Double>>' }),
      method('members', [], { return_type: 'Set<MemberToRemove>' }),
      method('reserved', [], { return_type: 'Set<Uuid>' }),
      method('total', [], { return_type: 'OptionalLong' }),
      method('assignments', [], { return_type: 'Map<Integer, List<Integer>>' }),
    ],
  });
  const extra = [
    coll,
    javaClass('common.Node', {}),
    javaClass('common.TopicPartition', {}),
    javaClass('common.MetricName', {}),
    javaClass('common.Metric', { kind: 'interface' }),
    javaClass('common.Uuid', {}),
    javaClass('common.config.ConfigResource', {}),
    javaClass('common.TopicPartitionReplica', {}),
    javaClass('common.acl.AclBinding', {}),
    javaClass('common.acl.AclBindingFilter', {}),
    javaClass('common.quota.ClientQuotaEntity', {}),
    javaClass('clients.admin.MemberToRemove', {}),
  ];
  const GOOD = {
    take: 'take(nodes: Iterable<Node>): void { void nodes; }',
    nodes: 'nodes(): Node[] { return []; }',
    names: 'names(): string[] { return []; }',
    tags: 'tags(): Set<string> { return new Set(); }',
    parts: 'parts(): TopicPartitionSet { return new TopicPartitionSet(); }',
    lags: 'lags(): TopicPartitionMap<bigint> { return new TopicPartitionMap(); }',
    metrics: 'metrics(): MetricNameMap<Metric> { return new MetricNameMap(); }',
    labels: 'labels(): Map<string, string> { return new Map(); }',
    label: 'label(labels: ReadonlyMap<string, string> | Readonly<Record<string, string>>): void { void labels; }',
    topics: 'topics(): Map<string, Node[]> { return new Map(); }',
    byId: 'byId(): UuidMap<bigint> { return new UuidMap(); }',
    byResource: 'byResource(): ConfigResourceMap<bigint> { return new ConfigResourceMap(); }',
    byReplica: 'byReplica(): TopicPartitionReplicaMap<string> { return new TopicPartitionReplicaMap(); }',
    byBinding: 'byBinding(): AclBindingMap<KafkaFuture<void>> { return new AclBindingMap(); }',
    byFilter: 'byFilter(): AclBindingFilterMap<string> { return new AclBindingFilterMap(); }',
    byEntity: 'byEntity(): ClientQuotaEntityMap<Map<string, number>> { return new ClientQuotaEntityMap(); }',
    members: 'members(): MemberToRemoveSet { return new MemberToRemoveSet(); }',
    reserved: 'reserved(): UuidSet { return new UuidSet(); }',
    total: 'total(): bigint | null { return null; }',
    assignments: 'assignments(): ReadonlyMap<number, readonly number[]> { return new Map(); }',
  };
  const source = (/** @type {Record<string, string>} */ members) =>
    "import { Node } from '../common/node';\nimport { TopicPartition } from '../common/topic_partition';\n" +
    "import type { MetricName } from '../common/metric_name';\nimport type { Metric } from '../common/metric';\nimport type { KafkaFuture } from '../common/kafka_future';\nimport { AclBindingFilterMap, AclBindingMap, ClientQuotaEntityMap, ConfigResourceMap, MemberToRemoveSet, MetricNameMap, TopicPartitionMap, TopicPartitionReplicaMap, TopicPartitionSet, UuidMap, UuidSet } from './collections';\n" +
    `void TopicPartition;\nexport class Coll {\n${Object.values(members)
      .map((m) => `  ${m}\n`)
      .join('')}}\n`;
  const files = (/** @type {Record<string, string>} */ members) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...classes, ...extra]),
      ...FILES,
      ...LIB,
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': FUTURE_TS,
      'src/common/node.ts': 'export class Node { private readonly b = 1; }\n',
      'src/common/topic_partition.ts': 'export class TopicPartition { private readonly b = 1; }\n',
      'src/common/metric_name.ts': 'export class MetricName { private readonly b = 1; }\n',
      'src/common/metric.ts': 'export interface Metric { metricValue(): unknown }\n',
      'src/producer/collections.ts':
        'export class TopicPartitionSet { private readonly b = 1; }\nexport class TopicPartitionMap<V> { private readonly v: V | null = null; }\n' +
        'export class MetricNameMap<V> { private readonly v: V | null = null; }\nexport class UuidMap<V> { private readonly v: V | null = null; }\n' +
        'export class ConfigResourceMap<V> { private readonly v: V | null = null; }\nexport class TopicPartitionReplicaMap<V> { private readonly v: V | null = null; }\n' +
        'export class MemberToRemoveSet { private readonly m = 1; }\nexport class UuidSet { private readonly u = 1; }\n' +
        'export class AclBindingMap<V> { private readonly v: V | null = null; }\nexport class AclBindingFilterMap<V> { private readonly v: V | null = null; }\n' +
        'export class ClientQuotaEntityMap<V> { private readonly v: V | null = null; }\n',
      'src/producer/coll.ts': source(members),
    });
  let r = lint(files(GOOD), [RULE]);
  assert.deepEqual(findings(r), [], r.text);
  for (const [name, member, finding] of [
    ['nodes', 'nodes(): Iterable<Node> { return []; }', 'Coll.nodes: return: Java Node[] is not TypeScript Iterable<Node>'],
    ['names', 'names(): Iterable<string> { return []; }', 'Coll.names: return: Java List<String> is not TypeScript Iterable<string>'],
    ['tags', 'tags(): string[] { return []; }', 'Coll.tags: return: Java Set<String> is not TypeScript string[]'],
    [
      'parts',
      'parts(): Set<TopicPartition> { return new Set(); }',
      'Coll.parts: return: Java Set<TopicPartition> is not TypeScript Set<TopicPartition>',
    ],
    [
      'lags',
      'lags(): TopicPartitionMap<number> { return new TopicPartitionMap(); }',
      'Coll.lags: return: Java Map<TopicPartition, Long> is not TypeScript TopicPartitionMap<number>',
    ],
    [
      'labels',
      'labels(): ReadonlyMap<string, string> { return new Map(); }',
      'Coll.labels: return: Java Map<String, String> is not TypeScript ReadonlyMap<string, string>',
    ],
    [
      'label',
      'label(labels: Record<string, number>): void { void labels; }',
      'Coll.label: parameter labels: Java Map<String, String> is not TypeScript Record<string, number>',
    ],
    [
      'byId',
      'byId(): Map<string, bigint> { return new Map(); }',
      'Coll.byId: return: Java Map<Uuid, Long> is not TypeScript Map<string, bigint>',
    ],
    [
      'byResource',
      'byResource(): UuidMap<bigint> { return new UuidMap(); }',
      'Coll.byResource: return: Java Map<ConfigResource, Long> is not TypeScript UuidMap<bigint>',
    ],
    [
      'byReplica',
      'byReplica(): Map<string, string> { return new Map(); }',
      'Coll.byReplica: return: Java Map<TopicPartitionReplica, String> is not TypeScript Map<string, string>',
    ],
    [
      'byBinding',
      'byBinding(): AclBindingFilterMap<KafkaFuture<void>> { return new AclBindingFilterMap(); }',
      'Coll.byBinding: return: Java Map<AclBinding, KafkaFuture<Void>> is not TypeScript AclBindingFilterMap<KafkaFuture<void>>',
    ],
    [
      'byFilter',
      'byFilter(): Map<string, string> { return new Map(); }',
      'Coll.byFilter: return: Java Map<AclBindingFilter, String> is not TypeScript Map<string, string>',
    ],
    [
      'byEntity',
      'byEntity(): ClientQuotaEntityMap<Map<string, string>> { return new ClientQuotaEntityMap(); }',
      'Coll.byEntity: return: Java Map<ClientQuotaEntity, Map<String, Double>> is not TypeScript ClientQuotaEntityMap<Map<string, string>>',
    ],
    [
      'members',
      'members(): Set<string> { return new Set(); }',
      'Coll.members: return: Java Set<MemberToRemove> is not TypeScript Set<string>',
    ],
    ['reserved', 'reserved(): Set<string> { return new Set(); }', 'Coll.reserved: return: Java Set<Uuid> is not TypeScript Set<string>'],
    ['total', 'total(): number | null { return null; }', 'Coll.total: return: Java OptionalLong is not TypeScript number | null'],
    [
      'assignments',
      'assignments(): Map<string, number[]> { return new Map(); }',
      'Coll.assignments: return: Java Map<Integer, List<Integer>> is not TypeScript Map<string, number[]>',
    ],
    [
      'metrics',
      'metrics(): Map<MetricName, Metric> { return new Map(); }',
      'Coll.metrics: return: Java Map<MetricName, Metric> is not TypeScript Map<MetricName, Metric>',
    ],
    [
      'topics',
      'topics(): Map<string, Iterable<Node>> { return new Map(); }',
      'Coll.topics: return: Java Map<String, List<Node>> is not TypeScript Map<string, Iterable<Node>>',
    ],
  ]) {
    r = lint(files({ ...GOOD, [name]: member }), [RULE]);
    assert.deepEqual(findings(r), [finding], member);
  }
});

test("a nested class's members are typed as its Java nested class's, and the nested class by its own name", () => {
  const outerClasses = [
    ...classes,
    javaClass('clients.producer.Outer'),
    javaClass('clients.producer.Outer$Inner', {
      overloads: [method('name', [], { return_type: 'String' }), method('self', [], { return_type: 'Inner' })],
    }),
  ];
  const outer = (/** @type {string} */ name) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex(outerClasses),
      ...FILES,
      ...LIB,
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': FUTURE_TS,
      'src/producer/outer.ts':
        'export class Outer {}\nexport declare namespace Outer {\n  export class Inner {\n' +
        `    name(): ${name};\n    self(): Inner;\n  }\n}\n`,
    });
  const r = lint(outer('string'), [RULE]);
  assert.equal(r.status, 0, r.text);
  assert.deepEqual(findings(lint(outer('number'), [RULE])), ['Outer.Inner.name: return: Java String is not TypeScript number']);
});

test("a form the JS conventions leave out (overload_shape.js LEFT_OUT) is not compared: subscribe's pattern is a SubscriptionPattern", () => {
  const consumer = javaClass('clients.consumer.Consumer', {
    kind: 'interface',
    overloads: [
      method('subscribe', ['Pattern'], { return_type: 'void', param_names: ['pattern'] }),
      method('subscribe', ['SubscriptionPattern'], { return_type: 'void', param_names: ['pattern'] }),
    ],
  });
  const pattern = javaClass('clients.consumer.SubscriptionPattern');
  const files = (/** @type {string} */ type) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...classes, consumer, pattern]),
      ...FILES,
      ...LIB,
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': FUTURE_TS,
      'src/consumer/subscription_pattern.ts': 'export class SubscriptionPattern {\n  pattern(): string { return ""; }\n}\n',
      'src/consumer/consumer.ts': `import type { SubscriptionPattern } from './subscription_pattern';\nexport interface Consumer {\n  subscribe(options: { pattern: ${type} }): void;\n  subscribe(pattern: ${type}): void;\n}\n`,
    });
  let r = lint(files('SubscriptionPattern'), [RULE]);
  assert.deepEqual(
    findings(r).filter((f) => f.startsWith('Consumer.')),
    [],
    r.text,
  );
  // The kept form is still compared.
  r = lint(files('string'), [RULE]);
  assert.deepEqual(
    findings(r).filter((f) => f.startsWith('Consumer.')),
    [
      'Consumer.subscribe: option pattern: Java SubscriptionPattern is not TypeScript string',
      'Consumer.subscribe#2: parameter pattern: Java SubscriptionPattern is not TypeScript string',
    ],
  );
});

test("the serde classes' rows: a deserializer's byte[] or ByteBuffer is a Buffer, a serializer returns Uint8Array, Long | T is bigint | number, Void is null and a UUID a string, there only", () => {
  const SERDE = 'org.apache.kafka.common.serialization.';
  const serializer = javaClass('common.serialization.Serializer', {
    kind: 'interface',
    overloads: [method('serialize', ['String', 'Object', 'T'], { return_type: 'byte[]', param_names: ['topic', 'headers', 'data'] })],
  });
  const deserializer = javaClass('common.serialization.Deserializer', {
    kind: 'interface',
    overloads: [
      method('deserialize', ['String', 'Object', 'byte[]'], { return_type: 'T', param_names: ['topic', 'headers', 'data'] }),
      method('deserialize', ['String', 'Object', 'ByteBuffer'], { return_type: 'T', param_names: ['topic', 'headers', 'data'] }),
    ],
  });
  /**
   * A serde class of the fixture: its Java forms, and what implements them.
   *
   * @param {string} name
   * @param {boolean} isSerializer
   * @param {string} type Java's type of its data
   * @param {string} supertypeFqn the interface's fqn, or '' for none
   */
  const serde = (name, isSerializer, type, supertypeFqn = `${SERDE}${isSerializer ? 'Serializer' : 'Deserializer'}`) =>
    javaClass(`common.serialization.${name}`, {
      supertypes: [isSerializer ? `Serializer<${type}>` : `Deserializer<${type}>`],
      supertype_fqns: [supertypeFqn === '' ? null : supertypeFqn],
      overloads: isSerializer
        ? [
            method('serialize', ['String', type], { return_type: 'byte[]', param_names: ['topic', 'data'] }),
            method('serialize', ['String', 'Object', 'T'], { return_type: 'byte[]', param_names: ['topic', 'headers', 'data'] }),
          ]
        : [
            method('deserialize', ['String', 'byte[]'], { return_type: type, param_names: ['topic', 'data'] }),
            method('deserialize', ['String', 'Object', 'ByteBuffer'], { return_type: type, param_names: ['topic', 'headers', 'data'] }),
          ],
    });
  const ts = (/** @type {string} */ name, /** @type {string} */ body) =>
    `declare class Buffer extends Uint8Array {}\nexport class ${name} {\n  constructor() {}\n${body}\n}\n`;
  const files = (/** @type {Record<string, string>} */ bodies, /** @type {string} */ longFqn = `${SERDE}Serializer`) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([
        ...classes,
        serializer,
        deserializer,
        serde('LongSerializer', true, 'Long', longFqn),
        serde('LongDeserializer', false, 'Long'),
        serde('VoidDeserializer', false, 'Void'),
        serde('UUIDSerializer', true, 'UUID'),
      ]),
      ...FILES,
      ...LIB,
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': FUTURE_TS,
      'src/common/serialization/long_serializer.ts': ts('LongSerializer', bodies.longSerializer),
      'src/common/serialization/long_deserializer.ts': ts('LongDeserializer', bodies.longDeserializer),
      'src/common/serialization/void_deserializer.ts': ts('VoidDeserializer', bodies.voidDeserializer),
      'src/common/serialization/uuid_serializer.ts': ts('UUIDSerializer', bodies.uuidSerializer),
    });
  const good = {
    longSerializer:
      '  serialize(options: { topic: string; headers: unknown; data: bigint | number | null }): Uint8Array | null { void options; return null; }',
    longDeserializer:
      '  deserialize(options: { topic: string; headers: unknown; data: Buffer | null }): bigint | null { void options; return null; }',
    voidDeserializer:
      '  deserialize(options: { topic: string; headers: unknown; data: Buffer | null }): null { void options; return null; }',
    uuidSerializer:
      '  serialize(options: { topic: string; headers: unknown; data: string | null }): Uint8Array | null { void options; return null; }',
  };
  let r = lint(files(good), [RULE]);
  assert.deepEqual(
    findings(r).filter((f) => f.includes('Serializer') || f.includes('Deserializer')),
    [],
    r.text,
  );
  // Each row refuses another type.
  r = lint(
    files({
      longSerializer:
        '  serialize(options: { topic: string; headers: unknown; data: bigint | null }): Buffer | null { void options; return null; }',
      longDeserializer:
        '  deserialize(options: { topic: string; headers: unknown; data: string | null }): bigint | number | null { void options; return null; }',
      voidDeserializer:
        '  deserialize(options: { topic: string; headers: unknown; data: Buffer | null }): undefined { void options; return undefined; }',
      uuidSerializer:
        '  serialize(options: { topic: string; headers: unknown; data: number | null }): Uint8Array | null { void options; return null; }',
    }),
    [RULE],
  );
  const bad = findings(r).filter((f) => f.includes('Serializer') || f.includes('Deserializer'));
  for (const expected of [
    /^LongSerializer\.serialize: option data: Java Long is not TypeScript /,
    /^LongDeserializer\.deserialize: option data: Java byte\[\] \| ByteBuffer is not TypeScript string/,
    /^LongDeserializer\.deserialize: return: Java Long is not TypeScript /,
    /^VoidDeserializer\.deserialize: return: Java Void is not TypeScript undefined/,
    /^UUIDSerializer\.serialize: option data: Java UUID is not TypeScript /,
  ]) {
    assert.ok(
      bad.some((f) => expected.test(f)),
      `${expected}: ${bad.join('\n')}`,
    );
  }
  // A class implementing no serde interface gets no serde row: its return is Java's byte[] returned, a Buffer.
  r = lint(files(good, ''), [RULE]);
  assert.ok(
    findings(r).some((f) => /^LongSerializer\.serialize: return: Java byte\[\] is not TypeScript Uint8Array/.test(f)),
    r.text,
  );
});

test("Admin.create's renamed configs is checked as the configuration, in its { configs } signature and its bare one", () => {
  const admin = javaClass('clients.admin.Admin', {
    kind: 'interface',
    overloads: [
      method('create', ['Properties'], { static: true, return_type: 'Admin', param_names: ['props'] }),
      method('create', ['Map'], { static: true, return_type: 'Admin', param_names: ['conf'] }),
    ],
  });
  const root = (/** @type {string} */ option) =>
    project({
      'tsconfig.json': TSCONFIG,
      'java-index.json': javaIndex([...classes, admin]),
      ...FILES,
      ...LIB,
      'src/producer/typed.ts': TYPED_TS,
      'src/common/kafka_future.ts': FUTURE_TS,
      'src/admin/admin.ts':
        'export type AdminClientConfigs = { readonly [key: string]: unknown };\nexport interface Admin {}\n' +
        `export const Admin: {\n  create(options: { configs: ${option} }): Admin;\n  create(configs: AdminClientConfigs): Admin;\n} = {\n` +
        '  create(options: unknown): Admin { void options; return {}; },\n};\n',
    });
  const r = lint(root('AdminClientConfigs'), [RULE]);
  assert.equal(r.status, 0, r.text);
  assert.deepEqual(findings(lint(root('number'), [RULE])), [
    'Admin.create: option configs: Java Properties | Map has no row in the table (TypeScript number)',
  ]);
});
