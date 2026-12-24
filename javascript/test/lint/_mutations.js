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

// The mutation smoke test of the rule linter
// (javascript/design/current/rule-linter/PLAN.md §6): a copy of the real src/
// and native/ passes every rule; one known violation per rule, injected into the
// copy, makes exactly that rule fail. It catches a rule whose path through
// the real sources is broken, which a fixture of the rule alone would miss.
//
// The cases are listed here once, and run by the files mutation_1.test.js
// to mutation_<PARTS>.test.js, each the cases whose index in MUTATIONS
// leaves its part when divided by PARTS (`mutationTests`), so
// Jest's workers run them side by side and every case runs once, under its
// own name (mutation_parts.test.js checks it). The copy is made and
// baselined once per run, before the parts start (`prepareCopy`, the lint
// project's globalSetup); each test lints a file copy of it in a folder of
// its own, so no mutation reaches another test or the shared copy (each part
// checks its digest last), and is judged from its one run: the sections of
// the report that fail are exactly its rules, ESLint's own errors and both
// baselines included.

const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

const { TODO_MARK, project, copy, lint, failedSections, baselineCurrent } = require('./_project');

const ROOT = path.join(__dirname, '..', '..');

/** The last line of every source's license header. */
const LICENSE_END = 'limitations under the License.\n';

/**
 * A copy of the client's src/, native/, tsconfig.json, package.json (the
 * CommonJS pin's), CLAUDE.md (whose rule
 * sentence check-no-todo exempts), both baselines, the mapping lists
 * (lint-mapping.json), the committed Java index (java-index.json) and
 * bindings header, with the findings the rules
 * report on the real tree now added to the copy's baselines
 * (`baselineCurrent`): the real tree may not follow every rule yet, and a
 * mutation is judged by what it adds.
 */
function realCopy() {
  const root = project({});
  for (const rel of [
    'src',
    'native',
    'tsconfig.json',
    'package.json',
    'CLAUDE.md',
    'lint-baseline.txt',
    'eslint-baseline.txt',
    'lint-mapping.json',
  ])
    copy(ROOT, root, rel);
  // The test that calls the test-only registration probe (check-native-registry).
  fs.mkdirSync(path.join(root, 'test', 'unit'), { recursive: true });
  copy(ROOT, root, 'test/unit/internal/native.test.js');
  fs.mkdirSync(path.join(root, 'test', 'unit', 'admin'), { recursive: true });
  copy(ROOT, root, 'test/unit/admin/kafka_admin_client.test.js');
  copy(ROOT, root, 'java-index.json');
  // The bindings header, where the lint helper looks for it.
  fs.copyFileSync(require('../../scripts/header').headerPath(), path.join(root, 'confluent_kafka_bindings.h'));
  baselineCurrent(root);
  return root;
}

/**
 * Replaces `from` (which must occur) by `to` in root-relative file `rel`.
 *
 * @param {string} root
 * @param {string} rel
 * @param {string} from
 * @param {string} to
 */
function edit(root, rel, from, to) {
  const file = path.join(root, rel);
  const text = fs.readFileSync(file, 'utf8');
  assert.ok(text.includes(from), `${rel} has no ${JSON.stringify(from)}`);
  fs.writeFileSync(file, text.replace(from, to));
}

/**
 * A mutation of the copy, and the rule (`rule`) or rules (`rules`) that must catch it.
 *
 * @typedef {{ rule?: string, rules?: string[], what: string, apply: (root: string) => void }} Mutation
 */

/**
 * The cases, in the order they are listed.
 *
 * @type {Mutation[]}
 */
const MUTATIONS = [
  {
    rule: 'check-no-todo',
    what: 'a marker in a comment',
    apply: (root) => edit(root, 'src/producer/kafka_producer.ts', LICENSE_END, `${LICENSE_END}// ${TODO_MARK} later\n`),
  },
  {
    rule: 'check-no-todo',
    what: 'a marker in the addon',
    apply: (root) => edit(root, 'native/producer.c', '#include', `/* ${TODO_MARK} */\n#include`),
  },
  {
    rule: 'check-exception-word',
    what: 'a C identifier with the word',
    apply: (root) => edit(root, 'native/error.c', '#include', 'static int last_exception_code;\n#include'),
  },
  {
    rule: 'check-exception-word',
    what: 'a TypeScript identifier with the word',
    apply: (root) => edit(root, 'src/common/kafka_future.ts', LICENSE_END, `${LICENSE_END}const lastException = 0;\nvoid lastException;\n`),
  },
  {
    rule: 'check-internal-members',
    what: 'a library-only member reached with bracket access',
    apply: (root) =>
      edit(root, 'src/producer/kafka_producer.ts', 'record.internalToNative(key, value)', "record['internalToNative'](key, value)"),
  },
  {
    rule: 'check-internal-members',
    what: 'an `@internal` member made private',
    apply: (root) =>
      edit(root, 'src/common/kafka_future.ts', '  abstract internalComplete(value: T', '  protected abstract internalComplete(value: T'),
  },
  {
    rule: 'check-java-line',
    what: 'a comment citing a Java line',
    apply: (root) =>
      edit(root, 'src/producer/record_metadata.ts', LICENSE_END, [LICENSE_END, "// As Java's Record", 'Metadata.java', ':49.\n'].join('')),
  },
  {
    rule: 'check-java-line',
    what: 'a verifiable client citing a Java line',
    apply: (root) => add(root, 'verifiable_clients/x.js', ['// As Java', "'s Sender", '.java:120 does.\n'].join('')),
  },
  {
    rule: 'check-source-line',
    what: 'a comment citing a Rust line',
    apply: (root) =>
      fs.appendFileSync(path.join(root, 'src/internal/duration.ts'), ["\n// As the core's mod", '.rs:120 reads it.\n'].join('')),
  },
  {
    rule: 'check-no-tracking-ids',
    what: 'a question ID beside a rule group',
    apply: (root) =>
      fs.appendFileSync(path.join(root, 'src/internal/duration.ts'), ['\n// (JS conventions, Signatures, ', 'Q', '22)\n'].join('')),
  },
  {
    rule: 'check-summaries',
    what: "a class's TSDoc summary removed",
    apply: (root) =>
      edit(
        root,
        'src/common/topic_partition.ts',
        '/**\n * A topic name and partition number\n */\nexport class TopicPartition {',
        'export class TopicPartition {',
      ),
  },
  {
    rule: 'check-summaries',
    what: "code before a native file's summary",
    apply: (root) => edit(root, 'native/record.c', `${LICENSE_END}\n`, `${LICENSE_END}\n\nstatic int first_line;\n`),
  },
  {
    rule: 'check-implementation-docs',
    what: 'a doc comment on a member implementing an interface member',
    apply: (root) =>
      edit(
        root,
        'src/producer/kafka_producer.ts',
        '  [Symbol.asyncDispose](): Promise<void> {',
        '  /** Closes the producer. */\n  [Symbol.asyncDispose](): Promise<void> {',
      ),
  },
  {
    rule: 'check-implementation-docs',
    what: 'a doc comment of one @remarks alone on a function implementing nothing',
    apply: (root) =>
      fs.appendFileSync(
        path.join(root, 'src/internal/duration.ts'),
        '\n/** @remarks Only a remark. */\nexport function remarked(x: number): number {\n  return x;\n}\n',
      ),
  },
];

/**
 * Appends `text` as a new public module `rel` of the copy.
 *
 * @param {string} root
 * @param {string} rel
 * @param {string} text
 */
function add(root, rel, text) {
  fs.mkdirSync(path.dirname(path.join(root, rel)), { recursive: true });
  fs.writeFileSync(path.join(root, rel), text);
}

MUTATIONS.push(
  {
    // A Java getter turned into a method: check-java-members finds no Java `getOffset`, and check-java-completeness misses `offset`.
    rules: ['check-java-members', 'check-java-completeness'],
    what: 'the offset getter renamed to a getOffset method',
    apply: (root) =>
      edit(
        root,
        'src/producer/record_metadata.ts',
        '  /** The offset of the record in the topic/partition, or -1 if hasOffset is false. */\n  readonly offset: bigint;',
        '  /**\n   * The offset of the record.\n   *\n   * @returns the offset\n   */\n  getOffset(): bigint {\n    return 0n;\n  }',
      ),
  },
  {
    rule: 'check-java-completeness',
    what: 'SslClientAuth.valueOf removed',
    apply: (root) => {
      const file = path.join(root, 'src/common/config/ssl_client_auth.ts');
      const text = fs.readFileSync(file, 'utf8');
      const method =
        /  \/\*\*\n   \* The constant named exactly `name`, Java's `valueOf\(String\)`[^]*?\n  static valueOf\(options: unknown\): SslClientAuth \{\n[^]*?\n  \}\n/.exec(
          text,
        );
      assert.ok(method, 'ssl_client_auth.ts has no valueOf()');
      fs.writeFileSync(file, text.replace(method[0], ''));
    },
  },
  {
    rule: 'check-java-completeness',
    what: 'SecurityProtocol.name removed',
    apply: (root) => {
      const file = path.join(root, 'src/common/security/auth/security_protocol.ts');
      const text = fs.readFileSync(file, 'utf8');
      const method = /  \/\*\*\n   \* The name of this constant[^]*?\n  name\(\): string \{\n[^]*?\n  \}\n/.exec(text);
      assert.ok(method, 'security_protocol.ts has no name()');
      fs.writeFileSync(file, text.replace(method[0], ''));
    },
  },
  {
    // Its entry on the list of invented names then matches nothing.
    rules: ['check-java-completeness', 'check-invented-names'],
    what: 'SecurityProtocol.toJSON removed',
    apply: (root) =>
      edit(
        root,
        'src/common/security/auth/security_protocol.ts',
        '  toJSON(key?: string): string {\n    void key;\n    return this.#name;\n  }\n',
        '',
      ),
  },
  {
    rule: 'check-data-objects',
    what: 'a public mutable field',
    apply: (root) => edit(root, 'src/common/security/auth/security_protocol.ts', 'readonly id: number;', 'id: number;'),
  },
  {
    rule: 'check-data-objects',
    what: "a data class's field made mutable",
    apply: (root) => edit(root, 'src/producer/producer_record.ts', '  readonly topic: string;\n', '  topic: string;\n'),
  },
  {
    rule: 'check-data-objects',
    what: "a data class's field turned into a get accessor",
    apply: (root) =>
      edit(
        root,
        'src/producer/record_metadata.ts',
        '  /** The partition the record was sent to */\n  readonly partition: number;',
        '  /** The partition the record was sent to */\n  get partition(): number {\n    return 0;\n  }',
      ),
  },
  {
    rule: 'check-data-objects',
    what: "an enum's name() turned into Java's public final field name",
    apply: (root) => {
      const file = path.join(root, 'src/common/security/auth/security_protocol.ts');
      const text = fs.readFileSync(file, 'utf8');
      const method = /  \/\*\*\n   \* The name of this constant[^]*?\n  name\(\): string \{\n[^]*?\n  \}\n/.exec(text);
      assert.ok(method, 'security_protocol.ts has no name()');
      fs.writeFileSync(
        file,
        text
          .replace(method[0], '')
          .replace('  #name: string;\n', "  /** Name of the security protocol. */\n  readonly name: string = '';\n  #name: string;\n"),
      );
    },
  },
  {
    rule: 'check-public-audience',
    what: 'an export translating an internal, non-Public Java class',
    apply: (root) => add(root, 'src/producer/internals/txn_partition_entry.ts', '/** An entry. */\nexport class TxnPartitionEntry {}\n'),
  },
  {
    rule: 'check-no-deprecated-translation',
    what: 'a translated deprecated constant',
    apply: (root) =>
      edit(
        root,
        'src/producer/producer_config.ts',
        'export class ProducerConfig {',
        "export class ProducerConfig {\n  /** Deprecated. */\n  static readonly PARTITIONER_ADPATIVE_PARTITIONING_ENABLE_CONFIG: string = 'x';",
      ),
  },
  {
    // On the Producer interface: dropped from KafkaProducer, the interface's
    // flush would also wait on nothing (check-type-mapping). MockProducer's
    // remark on its flush is then on a member that implements nothing.
    rules: ['check-implementation-docs', 'check-java-completeness'],
    what: 'a translated method dropped',
    apply: (root) => edit(root, 'src/producer/producer.ts', '  flush(): Promise<void>;\n', ''),
  },
  {
    rule: 'check-java-name',
    what: 'an export naming no Java class',
    apply: (root) => add(root, 'src/producer/record_meta.ts', '/** Metadata. */\nexport class RecordMeta {}\n'),
  },
  {
    // check-java-members reports the static-ness, and check-java-completeness no longer counts the static forId as translated.
    rules: ['check-java-members', 'check-java-completeness'],
    what: 'a static method made an instance method',
    // Every signature of it: the two overloads and the implementation.
    apply: (root) => {
      for (let i = 0; i < 3; i++) edit(root, 'src/common/security/auth/security_protocol.ts', 'static forId(', 'forId(');
    },
  },
  {
    // `is` stays: a `done` property is no translation of isDone(); and
    // KafkaFuture is no data class, so a get accessor is a finding too.
    rules: ['check-java-members', 'check-java-completeness', 'check-data-objects'],
    what: 'an isX method turned into a property without its is',
    apply: (root) => {
      edit(root, 'src/common/kafka_future.ts', '  abstract isDone(): boolean;\n', '  abstract get done(): boolean;\n');
    },
  },
  {
    rule: 'check-waiting-call-promise',
    what: 'flush returning void',
    apply: (root) =>
      edit(
        root,
        'src/producer/kafka_producer.ts',
        '  flush(): Promise<void>;\n  flush(options?: unknown): Promise<void> {',
        '  flush(): void;\n  flush(options?: unknown): void {',
      ),
  },
  {
    rule: 'check-overload-shape',
    what: "a key renamed in one ProducerRecord constructor's signature",
    apply: (root) =>
      edit(
        root,
        'src/producer/producer_record.ts',
        '    key: K | null;\n    /** The record contents, or null (a tombstone). */\n    value: V | null;\n    headers?: never;\n  });\n  /**\n   * Create a record with no key',
        '    recordKey: K | null;\n    /** The record contents, or null (a tombstone). */\n    value: V | null;\n    headers?: never;\n  });\n  /**\n   * Create a record with no key',
      ),
  },
  {
    rule: 'check-overload-shape',
    what: "the topic made optional in a ProducerRecord constructor's signature",
    apply: (root) => edit(root, 'src/producer/producer_record.ts', '    topic: string;\n', '    topic?: string;\n'),
  },
  {
    rule: 'check-overload-shape',
    what: "close({timeoutMs}) instead of Java's timeout",
    apply: (root) => edit(root, 'src/producer/kafka_producer.ts', '  timeout: Duration;\n};', '  timeoutMs: Duration;\n};'),
  },
  {
    // A signature that leaves another form's name open: a value holding it
    // would match that signature.
    rule: 'check-overload-shape',
    what: "a never closure dropped from a ProducerRecord constructor's signature",
    apply: (root) =>
      edit(
        root,
        'src/producer/producer_record.ts',
        '    key?: never;\n    /** The record contents, or null (a tombstone). */\n    value: V | null;\n    headers?: never;\n  });',
        '    key?: never;\n    /** The record contents, or null (a tombstone). */\n    value: V | null;\n  });',
      ),
  },
  {
    // check-type-mapping reads every signature, not only the first.
    rule: 'check-type-mapping',
    what: "a wrong option type in a later ProducerRecord constructor's signature",
    apply: (root) =>
      edit(
        root,
        'src/producer/producer_record.ts',
        '    partition: number | null;\n    timestamp?: never;\n    /** The key that will be included in the record, or null. */\n    key: K | null;\n    /** The record contents, or null (a tombstone). */\n    value: V | null;\n    headers?: never;',
        '    partition: string | null;\n    timestamp?: never;\n    /** The key that will be included in the record, or null. */\n    key: K | null;\n    /** The record contents, or null (a tombstone). */\n    value: V | null;\n    headers?: never;',
      ),
  },
  {
    rule: 'check-type-mapping',
    what: "a wrong option type in forId's options signature",
    apply: (root) =>
      edit(
        root,
        'src/common/security/auth/security_protocol.ts',
        "    /** The protocol's id. */\n    id: number;",
        "    /** The protocol's id. */\n    id: string;",
      ),
  },
  {
    // get() and get(long, TimeUnit), the TimeUnit merged into one Duration,
    // take one options object: a positional timeout is a wrong shape, and,
    // translating Java's `long timeout`, one not named `timeout`.
    rules: ['check-overload-shape', 'check-type-mapping'],
    what: 'KafkaFuture.get taking a positional timeout',
    apply: (root) => {
      edit(
        root,
        'src/common/kafka_future.ts',
        '   * @param options - the timeout\n   * @returns resolving to the result value',
        '   * @param timeoutMs - the timeout\n   * @returns resolving to the result value',
      );
      edit(
        root,
        'src/common/kafka_future.ts',
        '  abstract get(options: {\n    /**',
        '  abstract get(timeoutMs: number): Promise<T>;\n  abstract get(unused: {\n    /**',
      );
    },
  },
  {
    // The registry misses a use, flush's native path no longer resolves, and
    // so its Promise is no waiting call's.
    rules: ['check-type-mapping', 'check-waiting-call-promise', 'check-native-registry'],
    what: 'a registration removed from addon.c',
    apply: (root) =>
      edit(root, 'native/addon.c', '        {"producerFlush", NULL, js_producer_flush, NULL, NULL, NULL, napi_default, NULL},\n', ''),
  },
  {
    rule: 'check-native-registry',
    what: 'a second import of the loader',
    apply: (root) =>
      edit(
        root,
        'src/producer/kafka_producer.ts',
        "import native = require('../internal/native');",
        "import native = require('../internal/native');\nimport { ADDON_FILE } from '../internal/native_loader';\nvoid ADDON_FILE;",
      ),
  },
  {
    rule: 'check-type-mapping',
    what: "a field of another type than Java's",
    apply: (root) => edit(root, 'src/producer/record_metadata.ts', 'readonly offset: bigint;', 'readonly offset: number;'),
  },
  {
    rule: 'check-waiting-call-promise',
    what: 'flush returning void, its native call in a module helper',
    apply: (root) => {
      edit(
        root,
        'src/producer/kafka_producer.ts',
        '  flush(): Promise<void>;\n  flush(options?: unknown): Promise<void> {',
        '  flush(): void {\n    flushVia(this.#handle);\n  }\n\n  private oldFlush(options?: unknown): Promise<void> {',
      );
      fs.appendFileSync(
        path.join(root, 'src/producer/kafka_producer.ts'),
        '\nfunction flushVia(handle: ProducerHandle): void {\n  native.producerFlush(handle, () => undefined);\n}\n',
      );
    },
  },
  {
    rule: 'check-waiting-call-promise',
    what: 'flush returning void, its native call through an alias of the handle',
    apply: (root) =>
      edit(
        root,
        'src/producer/kafka_producer.ts',
        '  flush(): Promise<void>;\n  flush(options?: unknown): Promise<void> {',
        '  flush(): void {\n    const n = native;\n    n.producerFlush(this.#handle, () => undefined);\n  }\n\n  private oldFlush(options?: unknown): Promise<void> {',
      ),
  },
  {
    // The index keeps whenComplete's parameter as written,
    // BiConsumer<? super T, ? super Throwable>: the error a whenComplete
    // action gets stays `unknown`, never Error.
    rule: 'check-type-mapping',
    what: "whenComplete's error parameter typed Error",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        '  abstract whenComplete(action: KafkaFuture.BiConsumer<T | null, unknown>): KafkaFuture<T>;',
        '  abstract whenComplete(action: KafkaFuture.BiConsumer<T | null, Error | null>): KafkaFuture<T>;',
      ),
  },
  {
    // Only a rest parameter typed BareCheck<...> is skipped as the bare-value
    // check: one named `check` of another type is an extra positional
    // parameter, which no Java form has.
    rule: 'check-overload-shape',
    what: 'get(timeout) with an extra rest parameter named check',
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        '   * @param timeout - The maximum time to wait\n   * @returns resolving to the result value, rejecting with an\n   *   `ExecutionError` whose `cause` is the failure\n   */\n  abstract get(timeout: Duration): Promise<T>;',
        '   * @param timeout - The maximum time to wait\n   * @param check - Extra values\n   * @returns resolving to the result value, rejecting with an\n   *   `ExecutionError` whose `cause` is the failure\n   */\n  abstract get(timeout: Duration, ...check: string[]): Promise<T>;',
      ),
  },
  {
    // A narrowing of a Java type variable is a mismatch, at the bare parameter too.
    rule: 'check-type-mapping',
    what: "completedFuture's bare value narrowed to U & string",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        'static completedFuture<U>(value: U, ...check: BareCheck<U>): KafkaFuture<U>;',
        'static completedFuture<U>(value: U & string, ...check: BareCheck<U>): KafkaFuture<U>;',
      ),
  },
  {
    // getNow's bare Bare<T | null> is read as Java's T, and only that.
    rule: 'check-type-mapping',
    what: "getNow's bare value typed for another value",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        'getNow(valueIfAbsent: Bare<T | null>): T | null;',
        'getNow(valueIfAbsent: Bare<string | null>): T | null;',
      ),
  },
  {
    // Bare<T> is read as T only at a bare parameter: elsewhere a narrowing of T is a mismatch.
    rule: 'check-type-mapping',
    what: "thenApply's function narrowed: BaseFunction<T & string, R>",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        'thenApply<R>(fn: KafkaFuture.BaseFunction<T, R>): KafkaFuture<R>;',
        'thenApply<R>(fn: KafkaFuture.BaseFunction<T & string, R>): KafkaFuture<R>;',
      ),
  },
  {
    // An Extract of T is no T either.
    rule: 'check-type-mapping',
    what: "thenApply's function narrowed: BaseFunction<Extract<T, string>, R>",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        'thenApply<R>(fn: KafkaFuture.BaseFunction<T, R>): KafkaFuture<R>;',
        'thenApply<R>(fn: KafkaFuture.BaseFunction<Extract<T, string>, R>): KafkaFuture<R>;',
      ),
  },
  {
    // A return narrowed.
    rule: 'check-type-mapping',
    what: "thenApply's return narrowed: KafkaFuture<R & string>",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        'thenApply<R>(fn: KafkaFuture.BaseFunction<T, R>): KafkaFuture<R>;',
        'thenApply<R>(fn: KafkaFuture.BaseFunction<T, R>): KafkaFuture<R & string>;',
      ),
  },
  {
    // A type argument narrowed.
    rule: 'check-type-mapping',
    what: "whenComplete's value narrowed: (T & number) | null",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        'whenComplete(action: KafkaFuture.BiConsumer<T | null, unknown>): KafkaFuture<T>;',
        'whenComplete(action: KafkaFuture.BiConsumer<(T & number) | null, unknown>): KafkaFuture<T>;',
      ),
  },
  {
    // An option narrowed.
    rule: 'check-type-mapping',
    what: "getNow's option narrowed: (T & string) | null",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        '    valueIfAbsent: T | null;\n  }): T | null;',
        '    valueIfAbsent: (T & string) | null;\n  }): T | null;',
      ),
  },
  {
    // A return narrowed.
    rule: 'check-type-mapping',
    what: "getNow's return narrowed: (T & string) | null",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        '    valueIfAbsent: T | null;\n  }): T | null;',
        '    valueIfAbsent: T | null;\n  }): (T & string) | null;',
      ),
  },
  {
    // An option of a static member narrowed.
    rule: 'check-type-mapping',
    what: "completedFuture's option narrowed: U & string",
    apply: (root) =>
      edit(root, 'src/common/kafka_future.ts', '    /** The value. */\n    value: U;', '    /** The value. */\n    value: U & string;'),
  },
  {
    // And thenApply's function, BaseFunction<T, R>, takes the future's T.
    rule: 'check-type-mapping',
    what: "thenApply's function typed for another value",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        'thenApply<R>(fn: KafkaFuture.BaseFunction<T, R>): KafkaFuture<R>;',
        'thenApply<R>(fn: KafkaFuture.BaseFunction<number, R>): KafkaFuture<R>;',
      ),
  },
  {
    rule: 'check-type-mapping',
    what: 'a non-blocking method returning a Promise',
    apply: (root) =>
      edit(root, 'src/common/kafka_future.ts', '  abstract isCancelled(): boolean;\n', '  abstract isCancelled(): Promise<boolean>;\n'),
  },
  {
    rule: 'check-cb-twin-only',
    what: 'a blocking flush instead of its _cb twin',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    cbq_call_begin(env, &p->queue);\n    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);',
        '    {\n        kafka_common_Error_t* ffi_err = NULL;\n        FFI_DISCARD(kafka_producer_Producer_flush(p->view, &ffi_err));\n    }\n' +
          '    cbq_call_begin(env, &p->queue);\n    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);',
      ),
  },
  {
    rule: 'check-cb-twin-only',
    what: "a record's future read through the blocking get",
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    if (!w->timed) {\n        cbq_call_begin(env, &p->queue);\n        kafka_common_KafkaFuture_get_cb(ctx->future, future_on_wait, w);',
        '    {\n        kafka_common_Error_t* ffi_err = NULL;\n        FFI_DISCARD(kafka_common_KafkaFuture_get(ctx->future, &ffi_err));\n    }\n' +
          '    if (!w->timed) {\n        cbq_call_begin(env, &p->queue);\n        kafka_common_KafkaFuture_get_cb(ctx->future, future_on_wait, w);',
      ),
  },
  {
    rule: 'check-cb-twin-only',
    what: 'a blocking flush in a macro of util.h',
    apply: (root) => {
      edit(
        root,
        'native/util.h',
        '#define FFI_DISCARD(call) error_discard(FFI_ERR(call))\n',
        '#define FFI_DISCARD(call) error_discard(FFI_ERR(call))\n#define FLUSH_VIEW(view) FFI_DISCARD(kafka_producer_Producer_flush((view), &ffi_err))\n',
      );
      edit(
        root,
        'native/producer.c',
        '    cbq_call_begin(env, &p->queue);\n    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);',
        '    {\n        kafka_common_Error_t* ffi_err = NULL;\n        FLUSH_VIEW(p->view);\n    }\n' +
          '    cbq_call_begin(env, &p->queue);\n    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);',
      );
    },
  },
  {
    rule: 'check-out-err',
    what: 'an FFI_ERR dropped',
    apply: (root) =>
      edit(
        root,
        'native/values.c',
        '        err = FFI_ERR(kafka_Map_put_err(out->map, out->strings[2 * i], out->strings[2 * i + 1], &ffi_err));',
        '        kafka_Map_put_err(out->map, out->strings[2 * i], out->strings[2 * i + 1], &ffi_err);',
      ),
  },
  {
    rule: 'check-out-err',
    what: "the drain's read of the executor's error deleted",
    apply: (root) => edit(root, 'native/callback_queue.c', '        error_warn(env, !q->finalizing, ffi_take(&ffi_err));\n', ''),
  },
  {
    rule: 'check-out-err',
    what: 'the executor called with a NULL slot',
    apply: (root) => edit(root, 'native/callback_queue.c', 'q->execute(q->client, &ffi_err)', 'q->execute(q->client, NULL)'),
  },
  {
    rule: 'check-out-err',
    what: 'FFI_DISCARD around a call given another slot',
    apply: (root) =>
      edit(
        root,
        'native/values.c',
        '    if (map->map != NULL) error_warn(env, 1, FFI_ERR(kafka_Map_destroy_err(map->map, &ffi_err)));',
        '    kafka_common_Error_t* map_err = NULL;\n    if (map->map != NULL) error_warn(env, 1, FFI_ERR(kafka_Map_destroy_err(map->map, &map_err)));',
      ),
  },
  {
    // An unreference off the close path, too.
    rules: ['check-notify-hook', 'check-tsfn-lifetime'],
    what: 'a call added in cbq_notify',
    apply: (root) =>
      edit(
        root,
        'native/callback_queue.c',
        '    pthread_mutex_unlock(&q->notify_mtx);\n}\n\nint cbq_closed',
        '    pthread_mutex_unlock(&q->notify_mtx);\n    napi_unref_threadsafe_function(q->env, q->tsfn);\n}\n\nint cbq_closed',
      ),
  },
  {
    rule: 'check-notify-hook',
    what: 'a return between the lock and the unlock of cbq_notify',
    apply: (root) =>
      edit(
        root,
        'native/callback_queue.c',
        '    pthread_mutex_lock(&q->notify_mtx);\n    if (q->notify_open)',
        '    pthread_mutex_lock(&q->notify_mtx);\n    if (q->stopped) return;\n    if (q->notify_open)',
      ),
  },
  {
    rule: 'check-single-drainer',
    what: '__execute_callbacks_err called outside cbq_drain',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    if (producer_alive(p)) cbq_drain(env, &p->queue);',
        '    if (producer_alive(p)) cbq_drain(env, &p->queue);\n    kafka_common_Error_t* ffi_err = NULL;\n    FFI_DISCARD(kafka_producer_Producer__execute_callbacks_err(p->view, &ffi_err));',
      ),
  },
  {
    rule: 'check-completion-order',
    what: 'the delivery recorded before the user callback',
    apply: (root) => {
      edit(
        root,
        'src/producer/kafka_producer.ts',
        '      let failure: string | undefined;\n',
        '      let failure: string | undefined;\n      future.internalSetDelivery(metadata, error);\n',
      );
    },
  },
  {
    rule: 'check-completion-order',
    what: "the delivery callback's body moved into a module function recording the delivery first",
    apply: (root) => {
      const file = path.join(root, 'src/producer/kafka_producer.ts');
      const text = fs.readFileSync(file, 'utf8');
      const body =
        /    const onComplete = \(\n      built: RecordMetadata \| null,\n      error: Error \| null,\n      assigned\?: number,\n    \): string \| undefined \| Promise<string \| undefined> => \{\n[^]*?\n    \};\n/.exec(
          text,
        );
      assert.ok(body, 'kafka_producer.ts has no onComplete');
      fs.writeFileSync(
        file,
        text.replace(
          body[0],
          '    const onComplete = (built: RecordMetadata | null, error: Error | null, assigned?: number): string | undefined =>\n      deliver(future, userCallback, built ?? failedMetadata(topic, assigned ?? partition), error);\n',
        ) +
          '\nfunction deliver(future: KafkaFuture<RecordMetadata>, userCallback: Callback | null, metadata: RecordMetadata, error: Error | null): string | undefined {\n' +
          '  future.internalSetDelivery(metadata, error);\n  if (userCallback !== null) userCallback({ metadata, exception: error });\n  return undefined;\n}\n',
      );
    },
  },
  {
    rule: 'check-completion-order',
    what: 'the destroying guard guarding another statement than the report',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    if (!p->destroying) {\n        error_warn(env, !p->queue.finalizing, FFI_ERR(kafka_producer_Producer__set_callback_result_err(p->view, callback_id, NULL, report, &ffi_err)));\n    } else {\n        // Destroy completes the unreported callbacks itself.\n        error_discard(report);\n    }\n',
        '    if (!p->destroying) ctx->delivered = 1;\n    error_warn(env, !p->queue.finalizing, FFI_ERR(kafka_producer_Producer__set_callback_result_err(p->view, callback_id, NULL, report, &ffi_err)));\n',
      ),
  },
  {
    rule: 'check-ownership',
    what: 'a configuration never destroyed',
    apply: (root) =>
      edit(
        root,
        'native/config.c',
        '                    : FFI_ERR(kafka_producer_ProducerConfig_destroy_err((kafka_producer_ProducerConfig_t*)h->config, &ffi_err));\n',
        '                    : NULL;\n',
      ),
  },
  {
    rule: 'check-ownership',
    what: "the delivery callback's borrowed error destroyed through a cast",
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    ctx->delivered = 1;\n    send_ctx_maybe_destroy_future(env, ctx);\n    send_ctx_release(env, ctx);\n',
        '    error_discard((kafka_common_Error_t*)error);\n    ctx->delivered = 1;\n    send_ctx_maybe_destroy_future(env, ctx);\n    send_ctx_release(env, ctx);\n',
      ),
  },
  {
    rule: 'check-zero-copy',
    what: 'a memcpy of the key',
    apply: (root) =>
      edit(
        root,
        'native/record.c',
        '    out->bytes.len = (int32_t)length;',
        '    out->bytes.len = (int32_t)length;\n    memcpy((void*)out->bytes.data, data, length);',
      ),
  },
  {
    rule: 'check-zero-copy',
    what: 'a Uint8Array key copied by Buffer.from in src/',
    apply: (root) =>
      edit(
        root,
        'src/producer/producer_record.ts',
        '  if (isBytes(value)) return value;',
        '  if (isBytes(value)) return Buffer.from(value);',
      ),
  },
  {
    rule: 'check-zero-copy',
    what: "the key's Buffer released at delivery, not at the hand-over",
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    send_ctx_release_buffers(env, ctx);\n    if (!p->queue.finalizing && ctx->on_handover != NULL) {',
        '    if (!p->queue.finalizing && ctx->on_handover != NULL) {',
      ),
  },
  {
    rule: 'check-zero-copy',
    what: 'the Buffers released at the hand-over only on failure, otherwise at delivery',
    apply: (root) => {
      edit(
        root,
        'native/producer.c',
        '    send_ctx_release_buffers(env, ctx);\n    if (!p->queue.finalizing && ctx->on_handover != NULL) {',
        '    if (ctx->handover_failed) send_ctx_release_buffers(env, ctx);\n    if (!p->queue.finalizing && ctx->on_handover != NULL) {',
      );
      edit(root, 'native/producer.c', '    int deferred = 0;\n', '    int deferred = 0;\n    send_ctx_release_buffers(env, ctx);\n');
    },
  },
  {
    rule: 'check-zero-copy',
    what: 'the Buffers released at the hand-over only on failure',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    send_ctx_release_buffers(env, ctx);\n    if (!p->queue.finalizing && ctx->on_handover != NULL) {',
        '    if (ctx->handover_failed) send_ctx_release_buffers(env, ctx);\n    if (!p->queue.finalizing && ctx->on_handover != NULL) {',
      ),
  },
  {
    rule: 'check-zero-copy',
    what: "an accepted record's Buffers released by its delivery callback too",
    apply: (root) =>
      edit(root, 'native/producer.c', '    int deferred = 0;\n', '    int deferred = 0;\n    send_ctx_release_buffers(env, ctx);\n'),
  },
  {
    rule: 'check-zero-copy',
    what: 'a key copied with Buffer.concat in src/',
    apply: (root) =>
      edit(
        root,
        'src/producer/producer_record.ts',
        'if (isBytes(value)) return value;',
        'if (isBytes(value)) return Buffer.concat([value]);',
      ),
  },
  {
    rule: 'check-zero-copy',
    what: 'a key copied into Buffer.alloc with .set in src/',
    apply: (root) =>
      edit(
        root,
        'src/producer/producer_record.ts',
        'if (isBytes(value)) return value;',
        'if (isBytes(value)) return copyOf(value);\n  return null;\n}\n\nfunction copyOf(value: Uint8Array): Uint8Array {\n  const out = Buffer.alloc(value.length);\n  out.set(value);\n  return out;',
      ),
  },
  {
    rule: 'check-zero-copy',
    what: "the send's reference on the value's Buffer gone",
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '        || (!ctx->value.is_null && napi_create_reference(env, value, 1, &ctx->value_ref) != napi_ok)\n',
        '',
      ),
  },
  {
    rule: 'check-string-encoding',
    what: 'a config value encoded by Buffer.from outside encode.ts',
    apply: (root) =>
      edit(
        root,
        'src/internal/config.ts',
        "    case 'string':\n      return value;",
        "    case 'string':\n      return Buffer.from(value, 'utf8').toString();",
      ),
  },
  {
    rule: 'check-string-encoding',
    what: 'a header key encoded by TextEncoder',
    apply: (root) =>
      edit(
        root,
        'src/common/header/headers.ts',
        '      out[2 * i] = encodeLikeJava(key);',
        '      out[2 * i] = new TextEncoder().encode(key);',
      ),
  },
  {
    rule: 'check-no-binding-queue',
    what: 'a mutex in producer.c',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        'typedef struct SendCtx SendCtx;',
        'static pthread_mutex_t producer_lock = PTHREAD_MUTEX_INITIALIZER;\n\ntypedef struct SendCtx SendCtx;',
      ),
  },
  {
    rule: 'check-no-binding-queue',
    what: 'a send queue in a private helper of src/',
    apply: (root) =>
      add(
        root,
        'src/internal/send_queue.ts',
        `${fs.readFileSync(path.join(root, 'src/internal/native.ts'), 'utf8').split(LICENSE_END)[0]}${LICENSE_END}\n` +
          '/** Holds records back. */\nexport class SendQueue {\n  private readonly records: unknown[] = [];\n}\n',
      ),
  },
  {
    rule: 'check-single-drainer',
    what: 'the producer destroyed in its close completion',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    delete_ref(env, &ctx->done);\n    free(ctx);\n    cbq_call_end(env, &p->queue);\n}\n\n// producerClose',
        '    delete_ref(env, &ctx->done);\n    free(ctx);\n    producer_destroy(env, p);\n    cbq_call_end(env, &p->queue);\n}\n\n// producerClose',
      ),
  },
  {
    rule: 'check-single-drainer',
    what: 'the producer destroyed in its executor',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    return kafka_producer_Producer__execute_callbacks_err(((Producer*)client)->view, out_err);',
        '    Producer* p = (Producer*)client;\n    int32_t ran = kafka_producer_Producer__execute_callbacks_err(p->view, out_err);\n' +
          '    if (p->destroy_requested && !p->destroying) producer_destroy(p->env, p);\n    return ran;',
      ),
  },
  {
    rule: 'check-single-drainer',
    what: 'the finalizer destroying a producer without asking whether it is closed',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    int open = producer_alive(p) && !cbq_is_closed(&p->queue);\n    if (producer_alive(p) && cbq_is_closed(&p->queue)) producer_destroy(env, p);\n',
        '    int open = 0;\n    if (p->kp != NULL) producer_destroy(env, p);\n',
      ),
  },
  {
    rule: 'check-single-drainer',
    what: 'close() destroying the producer, not the finalizer',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '        kafka_producer_Producer_close_with_timeout_cb(p->view, timeout, close_on_complete, ctx);\n    }\n',
        '        kafka_producer_Producer_close_with_timeout_cb(p->view, timeout, close_on_complete, ctx);\n    }\n    producer_destroy(env, p);\n',
      ),
  },
  {
    // The directive does waive the field's finding: only kafka/directives fails.
    rule: 'check-directives',
    what: 'a kafka/ finding waived by an inline directive',
    apply: (root) =>
      edit(
        root,
        'src/common/security/auth/security_protocol.ts',
        'readonly id: number;',
        '// eslint-disable-next-line kafka/data-objects -- later\n  id: number;',
      ),
  },
  {
    rule: 'check-invented-names',
    what: 'an entry of the list of invented names that matches nothing',
    apply: (root) => edit(root, 'lint-mapping.json', '"invented": {\n', '"invented": {\n    "KafkaProducer.gone": "Removed.",\n'),
  },
  {
    rule: 'check-module-exports',
    what: "an index re-exporting another package's module",
    apply: (root) =>
      edit(
        root,
        'src/producer/index.ts',
        "export { KafkaProducer } from './kafka_producer';\n",
        "export { KafkaProducer } from './kafka_producer';\nexport { KafkaFuture } from '../common/kafka_future';\n",
      ),
  },
  {
    rule: 'check-internal-members',
    what: 'an FFI id on a class that is no error',
    apply: (root) =>
      edit(
        root,
        'src/common/header/headers.ts',
        'export class Headers implements Iterable<Header> {\n',
        'export class Headers implements Iterable<Header> {\n  private readonly _ffiId = 0;\n',
      ),
  },
  {
    rule: 'check-string-encoding',
    what: 'a second encoder in encode.ts, beside encodeLikeJava',
    apply: (root) => edit(root, 'src/internal/encode.ts', LICENSE_END, `${LICENSE_END}export const encoder = new TextEncoder();\n`),
  },
  {
    rule: 'check-config',
    what: 'a nested ESLint configuration',
    apply: (root) => add(root, 'src/producer/eslint.config.cjs', "'use strict';\n\nmodule.exports = [];\n"),
  },
);

// The checks of what the binding must not keep or repeat (javascript/CLAUDE.md, The rule linter).
MUTATIONS.push(
  {
    rule: 'check-no-closed-flag',
    what: 'a closed flag on the producer',
    apply: (root) =>
      edit(
        root,
        'src/producer/kafka_producer.ts',
        'export class KafkaProducer<K = Uint8Array, V = Uint8Array> implements Producer<K, V> {\n',
        'export class KafkaProducer<K = Uint8Array, V = Uint8Array> implements Producer<K, V> {\n  #closed = false;\n',
      ),
  },
  {
    rule: 'check-no-repeated-precondition',
    what: "Java's negative-timeout message in the duration helper",
    apply: (root) =>
      edit(root, 'src/internal/duration.ts', LICENSE_END, `${LICENSE_END}export const NEGATIVE = 'The timeout cannot be negative.';\n`),
  },
  {
    rule: 'check-tsfn-lifetime',
    what: 'the thread-safe function referenced outside the hold update, when the drain starts',
    apply: (root) =>
      edit(
        root,
        'native/callback_queue.c',
        'void cbq_drain(napi_env env, CallbackQueue* q) {\n',
        'void cbq_drain(napi_env env, CallbackQueue* q) {\n    napi_ref_threadsafe_function(env, q->tsfn);\n',
      ),
  },
  {
    rule: 'check-tsfn-lifetime',
    what: 'the thread-safe function unreferenced by cbq_closed itself, whatever call still waits',
    apply: (root) =>
      edit(
        root,
        'native/callback_queue.c',
        '    q->self_strong = 0;\n',
        '    q->self_strong = 0;\n    if (q->tsfn_alive) napi_unref_threadsafe_function(env, q->tsfn);\n',
      ),
  },
  {
    rule: 'check-tsfn-lifetime',
    what: "flush's _cb call made without being counted",
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    cbq_call_begin(env, &p->queue);\n    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);\n',
        '    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);\n',
      ),
  },
  {
    rule: 'check-tsfn-lifetime',
    what: 'the close completion ending its count before its JS callback ran',
    apply: (root) => {
      edit(
        root,
        'native/producer.c',
        '    delete_ref(env, &ctx->done);\n    free(ctx);\n    cbq_call_end(env, &p->queue);\n}\n\n// producerClose',
        '    delete_ref(env, &ctx->done);\n    free(ctx);\n}\n\n// producerClose',
      );
      edit(
        root,
        'native/producer.c',
        '    if (closed_now)\n        for (SendCtx* o',
        '    cbq_call_end(env, &p->queue);\n    if (closed_now)\n        for (SendCtx* o',
      );
    },
  },
  {
    rule: 'check-tsfn-lifetime',
    what: "flush's _cb call counted twice, by a second cbq_call_begin",
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    cbq_call_begin(env, &p->queue);\n    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);\n',
        '    cbq_call_begin(env, &p->queue);\n    cbq_call_begin(env, &p->queue);\n    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);\n',
      ),
  },
  {
    rule: 'check-tsfn-lifetime',
    what: "flush's cbq_call_begin under a condition its call is not under",
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    cbq_call_begin(env, &p->queue);\n    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);\n',
        '    if (p->owners > 2) cbq_call_begin(env, &p->queue);\n    kafka_producer_Producer_flush_cb(p->view, flush_on_complete, ctx);\n',
      ),
  },
  {
    rule: 'check-tsfn-lifetime',
    what: 'a cbq_call_begin in the pump, which makes no _cb call',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    if (producer_alive(p)) cbq_drain(env, &p->queue);\n',
        '    if (producer_alive(p)) cbq_drain(env, &p->queue);\n    cbq_call_begin(env, &p->queue);\n',
      ),
  },
  {
    rule: 'check-tsfn-lifetime',
    what: 'a cbq_call_end in the delivery callback, which no _cb call is handed',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '    ctx->delivered = 1;\n    send_ctx_maybe_destroy_future(env, ctx);\n    send_ctx_release(env, ctx);\n}\n',
        '    ctx->delivered = 1;\n    send_ctx_maybe_destroy_future(env, ctx);\n    send_ctx_release(env, ctx);\n    cbq_call_end(env, &p->queue);\n}\n',
      ),
  },
  {
    rule: 'check-tsfn-lifetime',
    what: "a second cbq_call_end in flush's completion, through a helper it calls",
    apply: (root) => {
      edit(
        root,
        'native/producer.c',
        'static void flush_on_complete(kafka_common_Error_t* error, void* opaque) {\n',
        'static void flush_count_end(Producer* p) {\n    cbq_call_end(p->env, &p->queue);\n}\n\nstatic void flush_on_complete(kafka_common_Error_t* error, void* opaque) {\n',
      );
      edit(
        root,
        'native/producer.c',
        '    free(ctx);\n    cbq_call_end(env, &p->queue);\n}\n\n// producerFlush',
        '    free(ctx);\n    flush_count_end(p);\n    cbq_call_end(env, &p->queue);\n}\n\n// producerFlush',
      );
    },
  },
  {
    rule: 'check-tsfn-lifetime',
    what: 'the producer marked closed when its close starts, before the core answered',
    apply: (root) =>
      edit(
        root,
        'native/producer.c',
        '"close(handle, timeoutMs, done)");\n        return NULL;\n    }\n    Producer* p = unwrap_producer(env, argv[0]);\n',
        '"close(handle, timeoutMs, done)");\n        return NULL;\n    }\n    Producer* p = unwrap_producer(env, argv[0]);\n    if (p != NULL) cbq_closed(env, &p->queue);\n',
      ),
  },
  {
    rule: 'check-default-helpers',
    what: 'a helper class of Java default methods that no interface asks for',
    apply: (root) => {
      const header = fs.readFileSync(path.join(root, 'src/internal/encode.ts'), 'utf8').split(LICENSE_END)[0] + LICENSE_END;
      add(
        root,
        'src/internal/callback_defaults.ts',
        `${header}\n/** Java's default methods of Callback. */\nexport class CallbackDefaults {}\n`,
      );
    },
  },
  {
    rule: 'check-native-wrappers',
    what: 'a MockProducer whose constructor builds no FFI mock, holding no native handle',
    apply: (root) => {
      edit(
        root,
        'src/producer/mock_producer.ts',
        '    this.#handle = outsideMarks(() => native.mockProducerCreate(autoComplete));\n',
        '    void autoComplete;\n    this.#handle = outsideMarks(() => ({}));\n',
      );
      // The addon's function is still used, outside the class.
      edit(
        root,
        'src/producer/mock_producer.ts',
        '/** The native producer handle',
        'function nativeMock(): object {\n  return native.mockProducerCreate(false);\n}\nvoid nativeMock;\n\n/** The native producer handle',
      );
    },
  },
  {
    rule: 'check-native-wrappers',
    what: 'KafkaFuture, which the JS conventions do not name, calling the addon itself',
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        '  static internalCreate<T>(record: boolean): KafkaFuture<T> {\n',
        '  static internalCreate<T>(record: boolean): KafkaFuture<T> {\n    native.previewNoticeDue();\n',
      ),
  },
  {
    rule: 'check-java-kind',
    what: "KafkaFuture's constructor no longer refusing KafkaFuture itself",
    apply: (root) =>
      edit(root, 'src/common/kafka_future.ts', '    if (new.target === KafkaFuture) {', '    if (new.target === undefined) {'),
  },
  {
    rule: 'check-java-kind',
    what: 'a TypeScript enum export',
    apply: (root) => add(root, 'src/producer/acks.ts', "/** The acks. */\nexport enum Acks {\n  ALL = 'all',\n}\n"),
  },
  {
    rule: 'check-java-supertypes',
    what: 'Node extending a base its Java class does not',
    apply: (root) => edit(root, 'src/common/node.ts', 'export class Node {', 'export class Node extends Object {'),
  },
  {
    rule: 'check-doc-size',
    what: "isDone's TSDoc past 150% of its Javadoc",
    apply: (root) =>
      edit(
        root,
        'src/common/kafka_future.ts',
        '   * via cancellation.\n',
        "   * via cancellation. It reads the future's state, which the client sets on the\n   * JavaScript thread when the record's delivery completes.\n",
      ),
  },
  {
    rule: 'check-encode-callers',
    what: 'the duration helper turning a string into bytes through encodeLikeJava',
    apply: (root) =>
      edit(
        root,
        'src/internal/duration.ts',
        LICENSE_END,
        `${LICENSE_END}import { encodeLikeJava } from './encode';\nvoid encodeLikeJava('x');\n`,
      ),
  },
  {
    rule: 'check-commonjs-pin',
    what: 'an exports entry with an import condition beside types and default',
    apply: (root) =>
      edit(
        root,
        'package.json',
        '"default": "./dist/producer/index.js"\n',
        '"default": "./dist/producer/index.js",\n      "import": "./dist/producer/index.mjs"\n',
      ),
  },
);

// The admin client's files: one injected violation per rule of the addon's
// and the sources' that reads them, so a rule written for the producer's
// names alone fails here.
MUTATIONS.push(
  {
    rule: 'check-cb-twin-only',
    what: 'an admin future read through the blocking get',
    apply: (root) =>
      edit(
        root,
        'native/admin.c',
        '    cbq_call_begin(env, &a->queue);\n    kafka_common_KafkaFuture_get_cb(f->future, future_on_wait, w);',
        '    {\n        kafka_common_Error_t* ffi_err = NULL;\n        FFI_DISCARD(kafka_common_KafkaFuture_get(f->future, &ffi_err));\n    }\n' +
          '    cbq_call_begin(env, &a->queue);\n    kafka_common_KafkaFuture_get_cb(f->future, future_on_wait, w);',
      ),
  },
  {
    rule: 'check-out-err',
    what: "an FFI_ERR dropped in the admin client's construction",
    apply: (root) =>
      edit(
        root,
        'native/admin.c',
        '        err = FFI_ERR(kafka_Map_put_err(props, strings[2 * i], strings[2 * i + 1], &ffi_err));',
        '        kafka_Map_put_err(props, strings[2 * i], strings[2 * i + 1], &ffi_err);',
      ),
  },
  {
    rule: 'check-single-drainer',
    what: "the admin client's __execute_callbacks_err called outside cbq_drain",
    apply: (root) =>
      edit(
        root,
        'native/admin.c',
        '    Admin* a = admin_mock_unwrap(env, argv[0]);\n    if (a == NULL) return NULL;\n    kafka_common_Error_t* ffi_err = NULL;\n    kafka_common_Error_t* err = FFI_ERR(kafka_admin_MockAdminClient_timeout_next_request_err',
        '    Admin* a = admin_mock_unwrap(env, argv[0]);\n    if (a == NULL) return NULL;\n    kafka_common_Error_t* ffi_err = NULL;\n    FFI_DISCARD(kafka_admin_Admin__execute_callbacks_err(a->view, &ffi_err));\n    kafka_common_Error_t* err = FFI_ERR(kafka_admin_MockAdminClient_timeout_next_request_err',
      ),
  },
  {
    rule: 'check-tsfn-lifetime',
    what: "the admin client's close made uncounted",
    apply: (root) =>
      edit(
        root,
        'native/admin.c',
        '        cbq_call_begin(env, &a->queue);\n        kafka_admin_Admin_close_cb(a->view, close_on_complete, ctx);',
        '        kafka_admin_Admin_close_cb(a->view, close_on_complete, ctx);',
      ),
  },
  {
    rule: 'check-ownership',
    what: 'a result whose destroy no descriptor names',
    apply: (root) =>
      edit(
        root,
        'native/admin_values.c',
        'ADMIN_RESULT_DESTROY_FN(kafka_admin_ListTopicsResult_destroy_err)',
        'ADMIN_RESULT_DESTROY_FN(kafka_admin_DescribeClusterResult_destroy_err)',
      ),
  },
  {
    rule: 'check-java-completeness',
    what: 'AclOperation.isUnknown removed',
    apply: (root) => {
      edit(root, 'src/common/acl/acl_operation.ts', "const IS_UNKNOWN_FORMS = new JavaForms('isUnknown', [[]], { reader: true });\n", '');
      edit(
        root,
        'src/common/acl/acl_operation.ts',
        '  /**\n   * Return true if this operation is UNKNOWN.\n   *\n   * @returns whether this is `UNKNOWN`\n   * @throws `TypeError` when it is given an argument: it only reads\n   */\n  isUnknown(): boolean {\n    IS_UNKNOWN_FORMS.match(undefined, arguments.length);\n    return this === AclOperation.UNKNOWN;\n  }\n',
        '',
      );
    },
  },
);

/**
 * A new folder holding a file copy of the prepared copy `prepared`: what a test lints and mutates.
 *
 * @param {string | undefined} prepared
 * @returns {string}
 */
function freshCopy(prepared) {
  assert.ok(prepared !== undefined, "the copy is prepared by the lint project's globalSetup");
  const root = project({});
  fs.cpSync(prepared, root, { recursive: true });
  return root;
}

/**
 * Judges a mutated copy's report: it fails, and the sections that fail
 * (`failedSections`: the rules, `eslint` for ESLint's own errors, and both
 * baselines) are exactly `rules`, in the report's order. A mutation that also
 * trips another rule, breaks ESLint's parse or leaves a stale baseline line
 * fails here.
 *
 * @param {import('./_project').Report} report
 * @param {string[]} rules
 */
function judge(report, rules) {
  assert.equal(report.status, 1, report.text);
  assert.deepEqual(failedSections(report), rules, report.text);
}

/** How many files the cases are spread over: mutation_1.test.js to mutation_<PARTS>.test.js. */
const PARTS = 4;

/**
 * The cases of part `part` (0 to PARTS - 1): those whose index in MUTATIONS
 * leaves `part` when divided by PARTS.
 *
 * @param {number} part
 */
function casesOf(part) {
  return MUTATIONS.filter((_, i) => i % PARTS === part);
}

/**
 * The rules a case must fail: each mutation names its rule or its rules.
 *
 * @param {Mutation} m
 * @returns {string[]}
 */
function rulesOf(m) {
  return /** @type {string[]} */ (m.rules || [m.rule]);
}

/**
 * The name of a case's test.
 *
 * @param {Mutation} m
 * @returns {string}
 */
function caseName(m) {
  return `${m.what} fails exactly ${rulesOf(m).join(' and ')}`;
}

/**
 * The mutation of `MUTATIONS` with rule `rule` and description `what`.
 *
 * @param {string} rule
 * @param {string} what
 */
function mutation(rule, what) {
  const m = MUTATIONS.find((x) => x.rule === rule && x.what === what);
  assert.ok(m !== undefined, `no mutation ${what} of ${rule}`);
  return m;
}

/**
 * Registers the tests of part `part` in the calling test file: the check of
 * its prepared copy, its cases and, in the last part, the judge's own tests.
 *
 * @param {number} part
 */
function mutationTests(part) {
  assert.ok(Number.isInteger(part) && part >= 0 && part < PARTS, `no part ${part}`);
  /** The baselined copy (`prepareCopy`), shared by every part: never linted itself, nor handed to a test. */
  const prepared = process.env[COPY_ENV];
  const preparedDigest = process.env[DIGEST_ENV];
  assert.ok(
    prepared !== undefined && preparedDigest !== undefined,
    `${COPY_ENV} is unset: the lint project's globalSetup (test/lint/_global_setup.js) prepares the copy`,
  );

  // The copy is shared, so its check runs once.
  if (part === 0) {
    test('the unmutated copy passes every rule', () => {
      const root = freshCopy(prepared);
      // Its baselines name files by relative path, as the committed ones do: a copy of it passes.
      for (const file of ['lint-baseline.txt', 'eslint-baseline.txt']) {
        const text = fs.readFileSync(path.join(root, file), 'utf8');
        assert.ok(!text.includes(/** @type {string} */ (prepared)), `${file} names the prepared copy's folder`);
        assert.ok(!text.includes(fs.realpathSync(/** @type {string} */ (prepared))), `${file} names the prepared copy's folder`);
      }
      const r = lint(root);
      assert.equal(r.status, 0, r.text);
    });
  }

  for (const m of casesOf(part)) {
    const rules = rulesOf(m);
    test(caseName(m), () => {
      const root = freshCopy(prepared);
      m.apply(root);
      judge(lint(root), rules);
    });
  }

  // The judge's own tests, in the last part: three mutations that are wrong on purpose, which it must reject.
  if (part === PARTS - 1) {
    test('the judge rejects a mutation that also trips a second rule', () => {
      const root = freshCopy(prepared);
      mutation('check-no-todo', 'a marker in a comment').apply(root);
      mutation('check-exception-word', 'a C identifier with the word').apply(root);
      const r = lint(root);
      assert.deepEqual(failedSections(r), ['check-no-todo', 'check-exception-word'], r.text);
      assert.throws(() => judge(r, ['check-no-todo']), assert.AssertionError);
    });

    test('the judge rejects a mutation that also leaves a stale baseline line', () => {
      const root = freshCopy(prepared);
      mutation('check-no-todo', 'a marker in a comment').apply(root);
      // A waiver of a file the copy does not have, in each baseline: a finding of the baseline itself.
      for (const file of ['lint-baseline.txt', 'eslint-baseline.txt']) fs.appendFileSync(path.join(root, file), 'prefix:src/gone/\n');
      const r = lint(root);
      assert.deepEqual(failedSections(r), ['check-no-todo', 'eslint-baseline.txt', 'lint-baseline.txt'], r.text);
      assert.throws(() => judge(r, ['check-no-todo']), assert.AssertionError);
    });

    test("the judge rejects a mutation that also breaks ESLint's parse", () => {
      const root = freshCopy(prepared);
      mutation('check-no-todo', 'a marker in a comment').apply(root);
      // A line no parser accepts, in a file ESLint lints and the TypeScript program does not read: ESLint's own error.
      fs.appendFileSync(path.join(root, 'test/unit/internal/native.test.js'), '\n)(\n');
      const r = lint(root);
      assert.deepEqual(failedSections(r), ['check-no-todo', 'eslint'], r.text);
      assert.throws(() => judge(r, ['check-no-todo']), assert.AssertionError);
    });
  }

  test('no test of this part changed the shared prepared copy', () => {
    assert.equal(treeDigest(prepared), preparedDigest);
  });
}

/** The environment variables through which `prepareCopy` hands the prepared copy and its digest to the parts. */
const COPY_ENV = 'KAFKA_JS_LINT_MUTATION_COPY';
const DIGEST_ENV = 'KAFKA_JS_LINT_MUTATION_COPY_DIGEST';

/**
 * Makes the baselined copy (`realCopy`) once, in the process that starts the
 * parts, and hands its path and digest to them through the environment.
 */
function prepareCopy() {
  const root = realCopy();
  process.env[COPY_ENV] = root;
  process.env[DIGEST_ENV] = treeDigest(root);
}

/**
 * A SHA-256 digest of every file under `root`: its relative path and its bytes.
 *
 * @param {string} root
 * @returns {string}
 */
function treeDigest(root) {
  const hash = crypto.createHash('sha256');
  const files = fs
    .readdirSync(root, { recursive: true, withFileTypes: true })
    .filter((e) => e.isFile())
    .map((e) => path.relative(root, path.join(e.parentPath, e.name)))
    .sort();
  for (const rel of files) {
    hash.update(`${rel}\0`);
    hash.update(fs.readFileSync(path.join(root, rel)));
    hash.update('\0');
  }
  return hash.digest('hex');
}

module.exports = { PARTS, MUTATIONS, casesOf, caseName, mutationTests, prepareCopy, treeDigest };
