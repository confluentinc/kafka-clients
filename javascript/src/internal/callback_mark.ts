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

// The mark of a send callback (JavaScript Binding Conventions, Threads and
// callbacks): each send callback the core delivers runs under a mark
// naming its producer by a private token, stacked on the marks already set, so
// every await in the callback carries it, as Python's asyncio producer carries
// its ContextVar. The mark ends once the callback has reported, so a timer the
// callback starts does not keep it. The token is never the producer:
// AsyncLocalStorage copies the mark onto everything made under it.

import { AsyncLocalStorage } from 'node:async_hooks';

/** A send callback's mark. */
export interface CallbackMark {
  /** The token of the producer whose callback runs. */
  readonly token: object;
  /** The mark already set where the callback runs. */
  readonly outer: CallbackMark | undefined;
  /** False once the callback has reported. */
  pending: boolean;
}

const marks = new AsyncLocalStorage<CallbackMark>();

/**
 * A new mark naming the producer of `token`, stacked on the mark already set.
 *
 * @param token - the producer's token
 * @returns the mark, pending
 */
export function newMark(token: object): CallbackMark {
  return { token, outer: marks.getStore(), pending: true };
}

/**
 * Runs `callback(arg)` under `mark`.
 *
 * @param mark - the callback's mark
 * @param callback - the user's callback
 * @param arg - its argument
 * @returns what the callback returned
 */
export function runMarked<A, R>(mark: CallbackMark, callback: (arg: A) => R, arg: A): R {
  return marks.run(mark, callback, arg);
}

/**
 * Ends `mark`: its callback has reported.
 *
 * @param mark - the callback's mark
 */
export function endMark(mark: CallbackMark): void {
  mark.pending = false;
}

/**
 * Runs `fn` outside every mark. A client is built through it: on Node 22 the
 * threadsafe function its construction makes takes the async context of the
 * code that builds it, and the client's drain runs its callbacks in that
 * context, so a client built inside another producer's pending callback
 * would run all its callbacks under that callback's mark.
 *
 * @param fn - what to run
 * @returns what `fn` returned
 */
export function outsideMarks<R>(fn: () => R): R {
  return marks.exit(fn);
}

/**
 * Whether the calling code runs inside a send callback, yet to report, of the
 * producer of `token`.
 *
 * @param token - the producer's token
 * @returns true inside such a callback
 */
export function inCallbackOf(token: object): boolean {
  for (let mark = marks.getStore(); mark !== undefined; mark = mark.outer) {
    if (mark.pending && mark.token === token) return true;
  }
  return false;
}
