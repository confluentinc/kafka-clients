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

// check-no-repeated-precondition (scripts/lint/rules/no_repeated_precondition.js).

const assert = require('node:assert/strict');

const { TSCONFIG, project, lint, findings } = require('./_project');

const RULE = 'check-no-repeated-precondition';

test("the binding's own checks, with their own messages, pass; a precondition named in a comment is no literal", () => {
  const r = lint(
    project({
      'tsconfig.json': TSCONFIG,
      'src/a.ts':
        "// The FFI answers 'The timeout cannot be negative.' itself.\n" +
        "export const NULL_TIMEOUT = 'timeout must not be null';\n" +
        'export const FORM = `close() takes one of (), (timeout); got a string`;\n',
      'native/a.c': '/* Invalid negative timeout */\nconst char* m = "must be a number";\n',
    }),
    [RULE],
  );
  assert.equal(r.status, 0, r.text);
});

test('each precondition message the FFI or the core checks is a finding, in TypeScript and in C', () => {
  const r = lint(
    project({
      'tsconfig.json': TSCONFIG,
      'src/a.ts':
        "export const A = 'The timeout cannot be negative.';\n" +
        'export const B = (ms: number): string => `Invalid negative timeout ${ms}`;\n',
      'native/a.c': 'const char* m = "Timeout must not be negative";\n',
    }),
    [RULE],
  );
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), [
    'src/a.ts:1: writes "The timeout cannot be negative.", the message of a precondition the binding does not repeat (Java\'s KafkaProducer.close and AsyncKafkaConsumer.close; the producer FFI\'s close checks it)',
    'src/a.ts:2: writes "Invalid negative timeout", the message of a precondition the binding does not repeat (Java\'s Timer; the consumer FFI checks a negative timeout)',
    'native/a.c:1: writes "Timeout must not be negative", the message of a precondition the binding does not repeat (the core\'s _with_timeout check, which the consumer FFI reports)',
  ]);
});

test('a message split across a + chain, across adjacent C literals or around a template value is a finding too', () => {
  const r = lint(
    project({
      'tsconfig.json': TSCONFIG,
      'src/a.ts':
        "export const A = 'The timeout cannot be ' +\n  'negative.';\n" +
        'export const B = (n: string): string => `Timeout must not be ${n}`;\n' +
        "export const C = (n: number): string => 'Invalid ' + `negative timeout ${n}`;\n" +
        // Too little of the message around the value: no finding.
        'export const D = (n: string): string => `Timeout ${n}`;\n',
      'native/a.c': 'const char* m = "KafkaConsumer is not safe "\n    "for multi-threaded access.";\n',
    }),
    [RULE],
  );
  assert.equal(r.status, 1);
  assert.deepEqual(
    findings(r).map((f) => f.split(', the message')[0]),
    [
      'src/a.ts:1: writes "The timeout cannot be negative."',
      'src/a.ts:3: writes "Timeout must not be negative"',
      'src/a.ts:4: writes "Invalid negative timeout"',
      'native/a.c:1: writes "is not safe for multi-threaded access"',
    ],
  );
});

test("the flush message of the send callback's mark is allowed only at its listed site, which must still write it", () => {
  const FLUSH = "'KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to deadlock.'";
  // At its site: no finding.
  let r = lint(project({ 'tsconfig.json': TSCONFIG, 'src/producer/kafka_producer.ts': `export const M = ${FLUSH};\n` }), [RULE]);
  assert.equal(r.status, 0, r.text);
  // Anywhere else, in TypeScript or in C: a finding, and the site that no
  // longer writes it is one too.
  r = lint(
    project({
      'tsconfig.json': TSCONFIG,
      'src/producer/kafka_producer.ts': 'export const M = 1;\n',
      'src/producer/mock_producer.ts': `export const M = ${FLUSH};\n`,
      'native/a.c': 'const char* m = "KafkaProducer.flush() invocation inside a callback is not permitted";\n',
    }),
    [RULE],
  );
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), [
    'src/producer/mock_producer.ts:1: writes "invocation inside a callback is not permitted", the message of a precondition the binding does not repeat (flush() inside a send callback, which the core refuses in its drain (Q46))',
    'native/a.c:1: writes "invocation inside a callback is not permitted", the message of a precondition the binding does not repeat (flush() inside a send callback, which the core refuses in its drain (Q46))',
    'src/producer/kafka_producer.ts: is the one site allowed to write "invocation inside a callback is not permitted", and writes it no more',
  ]);
});
