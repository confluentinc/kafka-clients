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

// The mark of a send callback alone (src/internal/callback_mark.ts; JS
// conventions, Threads and callbacks): a mark set and read, marks
// stacked, a mark carried across an await and onto what the callback starts
// until it ends, and a token never found under another's mark.

const assert = require('node:assert/strict');

const { endMark, inCallbackOf, newMark, runMarked } = require('../../../dist/internal/callback_mark');

test('a mark is found under runMarked, for its token only, and nowhere outside it', () => {
  const a = {};
  const b = {};
  assert.equal(inCallbackOf(a), false);
  const mark = newMark(a);
  assert.equal(mark.token, a);
  assert.equal(mark.outer, undefined);
  assert.equal(mark.pending, true);
  /** @type {boolean[]} */
  const seen = [];
  const returned = runMarked(
    mark,
    (/** @type {string} */ arg) => {
      seen.push(inCallbackOf(a), inCallbackOf(b));
      return `${arg}!`;
    },
    'x',
  );
  assert.equal(returned, 'x!');
  assert.deepEqual(seen, [true, false]);
  assert.equal(inCallbackOf(a), false);
  endMark(mark);
  assert.equal(mark.pending, false);
});

test('marks stack: a pending outer mark is found through an ended inner one, and an ended mark is not', () => {
  const a = {};
  const b = {};
  const outer = newMark(a);
  /** @type {Record<string, boolean>} */
  const seen = {};
  runMarked(
    outer,
    () => {
      const inner = newMark(b);
      assert.equal(inner.outer, outer);
      runMarked(
        inner,
        () => {
          seen.bothA = inCallbackOf(a);
          seen.bothB = inCallbackOf(b);
          endMark(inner);
          seen.afterInnerEndA = inCallbackOf(a);
          seen.afterInnerEndB = inCallbackOf(b);
          endMark(outer);
          seen.afterOuterEndA = inCallbackOf(a);
        },
        undefined,
      );
    },
    undefined,
  );
  assert.deepEqual(seen, { bothA: true, bothB: true, afterInnerEndA: true, afterInnerEndB: false, afterOuterEndA: false });
});

test("an await keeps the mark; a timer or Promise made before the end sees it, and one run after the end doesn't", async () => {
  const token = {};
  const mark = newMark(token);
  /** @type {Record<string, boolean>} */
  const seen = {};
  /** @type {(value?: unknown) => void} */
  let release = () => {};
  const held = new Promise((resolve) => (release = resolve));
  /** @type {Promise<void>[]} */
  const later = [];
  const done = runMarked(
    mark,
    async () => {
      await null;
      seen.afterAwait = inCallbackOf(token);
      // A timer that runs while the mark is pending sees it.
      later.push(
        new Promise((resolve) =>
          setTimeout(() => {
            seen.timerWhilePending = inCallbackOf(token);
            resolve();
          }, 1),
        ),
      );
      // A Promise reaction made under the mark, run after the mark ended, doesn't.
      later.push(held.then(() => void (seen.reactionAfterEnd = inCallbackOf(token))));
      // A timer started under the mark, run after it ended, doesn't.
      later.push(
        new Promise((resolve) =>
          setTimeout(() => {
            seen.timerAfterEnd = inCallbackOf(token);
            resolve();
          }, 50),
        ),
      );
    },
    undefined,
  );
  await done;
  await later[0];
  endMark(mark);
  release();
  await Promise.all(later);
  assert.deepEqual(seen, { afterAwait: true, timerWhilePending: true, reactionAfterEnd: false, timerAfterEnd: false });
});

test('another token is never found, even under a pending mark of a token with the same shape', () => {
  const mark = newMark(Object.freeze({}));
  const found = runMarked(mark, () => inCallbackOf(Object.freeze({})), undefined);
  assert.equal(found, false);
  endMark(mark);
});
