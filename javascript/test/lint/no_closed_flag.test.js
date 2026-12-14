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

// check-no-closed-flag (scripts/lint/rules/no_closed_flag.js).

const assert = require('node:assert/strict');

const { TSCONFIG, project, lint, findings } = require('./_project');

const RULE = 'check-no-closed-flag';

const CLEAN = {
  'tsconfig.json': TSCONFIG,
  'src/client.ts':
    'export class Client {\n  #handle = 1;\n  #readOnly = false;\n  close(): void { void this.#handle; void this.#readOnly; }\n}\n' +
    "export const READ_ONLY = 'RecordHeaders has been closed.';\n",
  'native/queue.c':
    '// p->closed in a comment is no code.\ntypedef struct { int open_hold; int closed_now; } Q;\n' +
    'int cbq_closed(Q* q) { q->open_hold = 0; return 1; }\nint cbq_is_closed(const Q* q) { return !q->open_hold; }\n',
  // The one comparison the rule accepts (ALLOWED): the core's error read, no message produced.
  'native/producer.c':
    'static int handover_owes_callback(const char* message) {\n' +
    '    return strcmp(message, "Cannot perform operation after producer has been closed") != 0;\n}\n',
};

/**
 * `native/producer.c` of CLEAN with `body` added after the accepted function.
 *
 * @param {string} body
 * @returns {string}
 */
const PRODUCER_WITH = (body) => CLEAN['native/producer.c'] + body;

test("a client with no closed state and no closed message passes: the queue's record of the core's answer is none", () => {
  const r = lint(project(CLEAN), [RULE]);
  assert.equal(r.status, 0, r.text);
});

test('each closed field, in a class or in C, and each closed message is a finding', () => {
  const r = lint(
    project({
      ...CLEAN,
      'src/client.ts':
        'export class Client {\n  #closed = false;\n  private _closing = false;\n  isClosed = false;\n}\n' +
        'export class Mock {\n  closed = false;\n  fail(): never { throw new Error(`MockProducer is already closed.`); }\n}\n' +
        "export const M = 'Cannot perform operation after producer has been closed';\n",
      'native/queue.c':
        'typedef struct { int closed; } Q;\nvoid f(Q* q) {\n  if (q->closed) return;\n  throw_error("This consumer has already been closed.");\n}\n',
    }),
    [RULE],
  );
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), [
    'src/client.ts:2: Client has the field #closed: the binding keeps no closed flag',
    'src/client.ts:3: Client has the field _closing: the binding keeps no closed flag',
    'src/client.ts:4: Client has the field isClosed: the binding keeps no closed flag',
    'src/client.ts:7: Mock has the field closed: the binding keeps no closed flag',
    'native/queue.c:1: names closed: the binding keeps no closed flag',
    'native/queue.c:3: names closed: the binding keeps no closed flag',
    'src/client.ts:8: writes Java\'s closed message "MockProducer is already closed.": only the core reports a closed client',
    'src/client.ts:10: writes Java\'s closed message "Cannot perform operation after producer has been closed": only the core reports a closed client',
    'native/queue.c:4: writes Java\'s closed message "This consumer has already been closed.": only the core reports a closed client',
  ]);
});

test('a closed message split across a + chain, adjacent C literals or a template is a finding', () => {
  const r = lint(
    project({
      ...CLEAN,
      'src/client.ts':
        "export const A = 'Cannot perform operation after producer ' + 'has been closed';\n" +
        'export const B = (who: string): string => `Cannot perform operation after ${who} has been closed`;\n',
      'native/queue.c': 'const char* m = "This consumer has " "already been closed.";\n',
    }),
    [RULE],
  );
  assert.equal(r.status, 1);
  assert.deepEqual(
    findings(r).map((f) => f.split(':').slice(0, 2).join(':')),
    ['src/client.ts:1', 'src/client.ts:2', 'native/queue.c:1'],
  );
});

test('the closed message is accepted only inside handover_owes_callback of native/producer.c', () => {
  const r = lint(
    project({
      ...CLEAN,
      'native/producer.c': PRODUCER_WITH(
        'static void refuse(void) {\n    throw_error("Cannot perform operation after producer has been closed");\n}\n',
      ),
      'native/queue.c':
        'static int handover_owes_callback(const char* m) {\n' +
        '    return strcmp(m, "Cannot perform operation after producer has been closed") != 0;\n}\n',
      'src/client.ts':
        "export function handover_owes_callback(m: string): boolean { return m !== 'Cannot perform operation after producer has been closed'; }\n",
    }),
    [RULE],
  );
  assert.equal(r.status, 1);
  const closed =
    'writes Java\'s closed message "Cannot perform operation after producer has been closed": only the core reports a closed client';
  assert.deepEqual(findings(r), [`src/client.ts:1: ${closed}`, `native/producer.c:5: ${closed}`, `native/queue.c:2: ${closed}`]);
});

test('an accepted comparison that is gone is a finding on its entry', () => {
  const r = lint(project({ ...CLEAN, 'native/producer.c': undefined }), [RULE]);
  assert.equal(r.status, 1);
  assert.deepEqual(findings(r), [
    "native/producer.c:handover_owes_callback:Cannot perform operation after producer has been closed: is allowed as the classification of a refused send's error, as Python's callback_owed and .NET's CallbackOwed: a closed producer's refusal owes no delivery callback, but nothing matches it any more: delete the entry",
  ]);
});
