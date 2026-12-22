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

// check-exception-word (scripts/lint/rules/exception_word.js).

const assert = require('node:assert/strict');

const { project, lint, findings } = require('./_project');

const RULE = 'check-exception-word';

const KEPT =
  'export class F { isCompletedExceptionally(): boolean { return false; } }\n' +
  'export class DeserializationExceptionOrigin {}\n' +
  'export type C = (options: { exception: unknown }) => void;\n' +
  'export class M {\n' +
  '  setSendException(sendException: unknown): void { void sendException; }\n' +
  '  setFlushException(flushException: unknown): void { void flushException; }\n' +
  '  setPartitionsForException(partitionsForException: unknown): void { void partitionsForException; }\n' +
  '  setCloseException(closeException: unknown): void { void closeException; }\n' +
  '  setInitTransactionException(initTransactionException: unknown): void { void initTransactionException; }\n' +
  '  setBeginTransactionException(beginTransactionException: unknown): void { void beginTransactionException; }\n' +
  '  setSendOffsetsToTransactionException(sendOffsetsToTransactionException: unknown): void { void sendOffsetsToTransactionException; }\n' +
  '  setCommitTransactionException(commitTransactionException: unknown): void { void commitTransactionException; }\n' +
  '  setAbortTransactionException(abortTransactionException: unknown): void { void abortTransactionException; }\n' +
  '}\n' +
  'export class N {\n' +
  '  setPollException(options: { exception: unknown }): void;\n' +
  '  setPollException(exception: unknown): void;\n' +
  '  setPollException(options: unknown): void { void options; }\n' +
  '  setOffsetsException(exception: unknown): void;\n' +
  '  setOffsetsException(options: unknown): void { void options; }\n' +
  '}\n';

test('identifiers without the word pass; comments and strings may name Java classes', () => {
  const root = project({
    'src/a.ts': `// IllegalStateException is Java's\n/** Throws an Exception. */\nexport const msg = 'KafkaException';\nexport const t = \`\${msg} Exception\`;\n${KEPT}`,
    'native/a.c':
      '// an Exception\nconst char* s = "Exception";\nint f(void) { return napi_is_exception_pending(0) + node_api_exception_x(); }\n',
  });
  const r = lint(root, [RULE]);
  assert.equal(r.status, 0, r.text);
  // src: msg, t, msg, F, isCompletedExceptionally, DeserializationExceptionOrigin, C, options, exception, M and its 9 setters, their
  // parameters and their 9 uses (Java's MockProducer error fields), N and its 5 signatures of setPollException and
  // setOffsetsException, their 5 parameters, its option key exception and the 2 uses (Java's MockConsumer setters);
  // native (every word token): const, char, s, int, f, void, return, and the two Node-API calls.
  assert.ok(r.out.includes('✅ check-exception-word: 60 item(s) checked'), r.text);
});

test('an identifier with the word, in any case, is a finding: TypeScript and C', () => {
  const root = project({
    'src/a.ts': `export class AnException {}\nexport function f(exceptionHandler: number, x = { EXCEPTION_KEY: 1 }) { return exceptionHandler + x.EXCEPTION_KEY; }\nclass G { #lastException = 0; }\n${KEPT}`,
    'native/a.c': '#define MY_EXCEPTION 1\nstatic int last_exception;\n',
  });
  const r = lint(root, [RULE]);
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), [
    'src/a.ts:1: identifier `AnException` contains "exception"',
    'src/a.ts:2: identifier `exceptionHandler` contains "exception"',
    'src/a.ts:2: identifier `EXCEPTION_KEY` contains "exception"',
    'src/a.ts:2: identifier `exceptionHandler` contains "exception"',
    'src/a.ts:2: identifier `EXCEPTION_KEY` contains "exception"',
    'src/a.ts:3: identifier `#lastException` contains "exception"',
    'native/a.c:1: identifier `MY_EXCEPTION` contains "exception"',
    'native/a.c:2: identifier `last_exception` contains "exception"',
  ]);
  assert.ok(r.err.includes('❌ check-exception-word: 8 finding(s).'));
  assert.ok(
    r.err.includes(
      'Rename it after the Error: the word "exception" appears only in comments and strings about the Java client (root CLAUDE.md §2, §4).',
    ),
  );
});

test('`exception` is exempt only as a property name: a local, a parameter or a catch binding is a finding', () => {
  const root = project({
    'src/a.ts':
      'export function f(o: { exception: number }) { const { exception: e } = o; const { exception } = o; return { exception, e, x: o.exception }; }\n' +
      'export function g(exception: number) { try { return exception; } catch (exception) { return 0; } }\n' +
      'export const exception = 1;\n' +
      KEPT,
    'native/a.c': 'int a;\n',
  });
  const r = lint(root, [RULE]);
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), [
    'src/a.ts:2: identifier `exception` contains "exception"',
    'src/a.ts:2: identifier `exception` contains "exception"',
    'src/a.ts:2: identifier `exception` contains "exception"',
    'src/a.ts:3: identifier `exception` contains "exception"',
  ]);
});

test("`exception` is exempt as the name of FilterResult's getter only: the same method on another class is a finding", () => {
  const root = project({
    'src/a.ts':
      'export class FilterResult { exception(): number { return 1; } }\n' +
      'export class Other { exception(): number { return 1; } }\n' +
      KEPT,
    'native/a.c': 'int a;\n',
  });
  const r = lint(root, [RULE]);
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), ['src/a.ts:2: identifier `exception` contains "exception"']);
});

test("`exception` is exempt as the parameter of TopicMetadataAndConfig's constructor only: another class's is a finding", () => {
  const root = project({
    'src/a.ts':
      'export class TopicMetadataAndConfig { constructor(exception: number | null); constructor(options: unknown) { void options; } }\n' +
      'export class Other { constructor(exception: number | null) { void exception; } }\n' +
      KEPT,
    'native/a.c': 'int a;\n',
  });
  const r = lint(root, [RULE]);
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), [
    'src/a.ts:2: identifier `exception` contains "exception"',
    'src/a.ts:2: identifier `exception` contains "exception"',
  ]);
});

test('an exemption no identifier uses is a finding', () => {
  const root = project({ 'src/a.ts': 'export const a = 1;\n', 'native/a.c': 'int a;\n' });
  const r = lint(root, [RULE]);
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), [
    'isCompletedExceptionally: exempt as Java\'s KafkaFuture#isCompletedExceptionally, which javascript/CLAUDE.md keeps ("KafkaFuture is Java\'s"), but no src/ identifier is named so: delete the exemption',
    "sendException: exempt as Java's public field MockProducer#sendException, the parameter of its setter (plan §5 item 2; Python's set_send_exception), but no src/ identifier is named so: delete the exemption",
    "setSendException: exempt as the setter of Java's public field MockProducer#sendException (plan §5 item 2: a Java public mutable field is a setter only), but no src/ identifier is named so: delete the exemption",
    "flushException: exempt as Java's public field MockProducer#flushException, the parameter of its setter (plan §5 item 2; Python's set_flush_exception), but no src/ identifier is named so: delete the exemption",
    "setFlushException: exempt as the setter of Java's public field MockProducer#flushException (plan §5 item 2: a Java public mutable field is a setter only), but no src/ identifier is named so: delete the exemption",
    "partitionsForException: exempt as Java's public field MockProducer#partitionsForException, the parameter of its setter (plan §5 item 2; Python's set_partitions_for_exception), but no src/ identifier is named so: delete the exemption",
    "setPartitionsForException: exempt as the setter of Java's public field MockProducer#partitionsForException (plan §5 item 2: a Java public mutable field is a setter only), but no src/ identifier is named so: delete the exemption",
    "closeException: exempt as Java's public field MockProducer#closeException, the parameter of its setter (plan §5 item 2; Python's set_close_exception), but no src/ identifier is named so: delete the exemption",
    "setCloseException: exempt as the setter of Java's public field MockProducer#closeException (plan §5 item 2: a Java public mutable field is a setter only), but no src/ identifier is named so: delete the exemption",
    "initTransactionException: exempt as Java's public field MockProducer#initTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_init_transaction_exception), but no src/ identifier is named so: delete the exemption",
    "setInitTransactionException: exempt as the setter of Java's public field MockProducer#initTransactionException (a Java public mutable field is a setter only), but no src/ identifier is named so: delete the exemption",
    "beginTransactionException: exempt as Java's public field MockProducer#beginTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_begin_transaction_exception), but no src/ identifier is named so: delete the exemption",
    "setBeginTransactionException: exempt as the setter of Java's public field MockProducer#beginTransactionException (a Java public mutable field is a setter only), but no src/ identifier is named so: delete the exemption",
    "sendOffsetsToTransactionException: exempt as Java's public field MockProducer#sendOffsetsToTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_send_offsets_to_transaction_exception), but no src/ identifier is named so: delete the exemption",
    "setSendOffsetsToTransactionException: exempt as the setter of Java's public field MockProducer#sendOffsetsToTransactionException (a Java public mutable field is a setter only), but no src/ identifier is named so: delete the exemption",
    "commitTransactionException: exempt as Java's public field MockProducer#commitTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_commit_transaction_exception), but no src/ identifier is named so: delete the exemption",
    "setCommitTransactionException: exempt as the setter of Java's public field MockProducer#commitTransactionException (a Java public mutable field is a setter only), but no src/ identifier is named so: delete the exemption",
    "abortTransactionException: exempt as Java's public field MockProducer#abortTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_abort_transaction_exception), but no src/ identifier is named so: delete the exemption",
    "setAbortTransactionException: exempt as the setter of Java's public field MockProducer#abortTransactionException (a Java public mutable field is a setter only), but no src/ identifier is named so: delete the exemption",
    "DeserializationExceptionOrigin: exempt as Java's nested enum RecordDeserializationException.DeserializationExceptionOrigin: only a class name's Exception suffix becomes Error (javascript/CLAUDE.md, JavaScript Binding Conventions, Names), as the Python client keeps the name, but no src/ identifier is named so: delete the exemption",
    "setPollException: exempt as Java's MockConsumer#setPollException(KafkaException), as Python's set_poll_exception, but no src/ identifier is named so: delete the exemption",
    "setOffsetsException: exempt as Java's MockConsumer#setOffsetsException(KafkaException), as Python's set_offsets_exception, but no src/ identifier is named so: delete the exemption",
    "exception: exempt as the parameter of Java's Callback#onCompletion, a named parameter of the send callback's one object, and of MockConsumer#setPollException and #setOffsetsException and Java's CreateTopicsResult.TopicMetadataAndConfig constructor, an option key (javascript/CLAUDE.md \"Java shape, JS idiom\": parameters are named as Java names them, as the Python client's are), as a property name, as the parameter of those two setters' signatures, and as that constructor's bare value, the name of its parameter; and Java's getter DeleteAclsResult.FilterResult#exception(), as the name of that method, but no src/ identifier is named so: delete the exemption",
  ]);
});

test('a baseline line waives a finding', () => {
  const root = project({
    'src/a.ts': `export const anException = 1;\n${KEPT}`,
    'native/a.c': 'int a;\n',
    'eslint-baseline.txt': 'exception-word src/a.ts:1\n',
  });
  assert.equal(lint(root, [RULE]).status, 0);
});

test('cannot run without C sources, or without the typescript package', () => {
  let r = lint(project({ 'src/a.ts': KEPT }), [RULE]);
  assert.equal(r.status, 1);
  assert.deepEqual(r.err.slice(0, 2), ['', '❌ check-exception-word: cannot run, no C sources under native/']);
  r = lint(project({ 'src/a.ts': KEPT, 'native/a.c': 'int a;\n' }), [RULE], {
    loadTypescript: () => {
      throw new Error("Cannot find module 'typescript'");
    },
  });
  assert.deepEqual(r.err.slice(0, 2), [
    '',
    "❌ check-exception-word: cannot run, cannot load the typescript package (Cannot find module 'typescript'): run `npm ci` in javascript/",
  ]);
  assert.equal(r.status, 1);
});

test('sources without identifiers fail: 0 items checked', () => {
  const r = lint(
    project({
      'src/a.ts': '// nothing\n',
      'native/a.c': '/* nothing */\n',
      // The unused exemption is waived, so only the count is left.
      'eslint-baseline.txt': `unused-exemption isCompletedExceptionally\nunused-exemption exception\nunused-exemption sendException\nunused-exemption setSendException\nunused-exemption flushException\nunused-exemption setFlushException\nunused-exemption partitionsForException\nunused-exemption setPartitionsForException\nunused-exemption closeException\nunused-exemption setCloseException\nunused-exemption initTransactionException\nunused-exemption setInitTransactionException\nunused-exemption beginTransactionException\nunused-exemption setBeginTransactionException\nunused-exemption sendOffsetsToTransactionException\nunused-exemption setSendOffsetsToTransactionException\nunused-exemption commitTransactionException\nunused-exemption setCommitTransactionException\nunused-exemption abortTransactionException\nunused-exemption setAbortTransactionException\nunused-exemption DeserializationExceptionOrigin\nunused-exemption setPollException\nunused-exemption setOffsetsException\n`,
    }),
    [RULE],
  );
  assert.equal(r.status, 1);
  assert.ok(r.err.includes('❌ check-exception-word: 0 item(s) checked; a rule that checks nothing cannot pass'), r.text);
});
