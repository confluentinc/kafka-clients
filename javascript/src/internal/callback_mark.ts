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
// callbacks): the AsyncLocalStorage a KafkaProducer runs each send callback
// under (src/producer/kafka_producer.ts), here so that every client can be
// built outside it.

import { AsyncLocalStorage } from 'node:async_hooks';

/**
 * A send callback's mark: the name of the producer whose callback runs, until
 * the callback has reported to the core, and the mark the callback was
 * delivered under. The name is a token the producer owns, never the producer:
 * whatever the callback starts keeps the mark, and must not keep the
 * producer from being collected.
 */
export type CallbackMark = { readonly name: object; readonly outer: CallbackMark | undefined; reported: boolean };

// The marks of the send callbacks the current code runs in, carried across
// each callback's awaits: Java's Thread.currentThread() == ioThread, which the
// core sees only during a callback's synchronous part in its drain.
export const IN_SEND_CALLBACK = new AsyncLocalStorage<CallbackMark>();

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
  return IN_SEND_CALLBACK.exit(fn);
}
