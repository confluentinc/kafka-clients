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

/**
 * The public classes of Java's `org.apache.kafka.clients.producer` this
 * client has.
 *
 * Left out because the C FFI has no entry point for them:
 * `KafkaProducer.clientInstanceId`, `registerMetricForSubscription` and
 * `unregisterMetricFromSubscription`, and `MockProducer`'s
 * `clientInstanceId`, `disableTelemetry`, `injectTimeoutException`,
 * `setClientInstanceId`, `registerMetricForSubscription`,
 * `unregisterMetricFromSubscription` and `addedMetrics`.
 *
 * Left out because it takes an untranslated type:
 * `MockProducer(Cluster, boolean, Partitioner, Serializer, Serializer)`, so a
 * mock's cluster is always Java's `Cluster.empty()`.
 *
 * `ProducerConfig` holds Java's constants only, as its `ConfigDef` machinery
 * is not translated: `ProducerConfig(Properties)`, `ProducerConfig(Map)`,
 * `configNames()`, `configDef()` and `main(String[])` are left out, and
 * constructing it throws `TypeError`. Its constants include those Java's class
 * inherits from `AbstractConfig`, such as `CONFIG_PROVIDERS_CONFIG`.
 *
 * Serializers: whether a serializer's methods must all be async is not
 * decided yet. The functions of `key.serializer` and `value.serializer` get
 * the configuration with the generated `client.id`, once the core has checked
 * it. The keys a serde config function reads reach the core, which lists the
 * ones it doesn't use *(deviation: Java's `originals()` marks them used, so
 * Java doesn't list them. Why: a client copies its config handle
 * (`copy_for_client`) without the handle's record of the keys used, so an
 * `ignore()` on the handle can't reach the client's unused-keys line. Goes
 * when: the core keeps that record in the copy; the binding then marks them
 * with `ignore`, an additive change)*.
 *
 * Transactions: a send is part of the transaction once its `send()` Promise
 * has resolved. `commitTransaction()` waits for its delivery, so there's no
 * need to await `future.get()` first. A send whose Promise hasn't resolved
 * yet may be left out: one that reaches the producer after the commit
 * rejects as a send outside a transaction does, with Java's
 * `IllegalStateError`, and, as in Java, its record is appended anyway and is
 * committed with the first later transaction that writes to its partition;
 * until then a commit that doesn't write there waits for it and rejects with
 * `TimeoutError` after `max.block.ms`, an abort fails the record, and
 * `close()` waits until it expires. So await the
 * sends, and `beginTransaction()`, which returns a Promise *(deviation, as in
 * Python: Java's returns at once)*, before going on. A transaction call made
 * while another is pending rejects with `ConcurrentModificationError`
 * *(deviation: Java's second `initTransactions()`, `commitTransaction()` or
 * `abortTransaction()` shares the pending result. Why: the core's answer.
 * Goes when: the FFI answers as Java does)*, except while a commit or abort
 * that has succeeded waits for its callbacks. That wait has no time limit
 * *(deviation: Java's commit times out after `max.block.ms`. Why: after a
 * successful commit or abort the core waits, with no time limit, for the
 * reports of every earlier send callback, so a slow callback Promise delays
 * the call and one that never settles keeps it pending. Goes when: the core
 * bounds that wait by `max.block.ms`, as Java's `commitTransaction` is
 * bounded)*.
 * Inside one of a `KafkaProducer`'s send callbacks, before or after its first
 * `await`, the five transaction calls of that producer reject at once with a
 * `KafkaError` naming the call *(deviation: four of Java's block its I/O thread until
 * `max.block.ms`, and its `beginTransaction()` succeeds. Why: a commit or
 * abort awaited there would end the transaction and then never settle, as it
 * waits for that same callback. Goes when: never)*. Awaiting there the future
 * of the callback's own record, or of a later one, stays an anti-pattern: it
 * waits for the callback itself. `MockProducer` refuses none of them, as
 * Java's mock doesn't; its `commitTransaction()` and `abortTransaction()`
 * commit or abort even when a callback they run throws *(deviation: Java's
 * mock stops at the throw. Why: the core's mock commits before the callbacks
 * run. Goes when: the core's mock runs them first)*, and awaited from one of
 * its own callbacks they never settle unless they fail first. A mock's
 * transaction call made while another is pending rejects with
 * `ConcurrentModificationError` too *(deviation: Java's mock answers each
 * call from its state. Why: the core's mock takes the producer's `_cb` path.
 * Goes when: the FFI answers as Java does)*, and a `null` group metadata is
 * `IllegalArgumentError` *(deviation: Java's mock throws
 * `NullPointerException`. Why: the FFI checks its mandatory parameters. Goes
 * when: the FFI's mock throws Java's error)*. A `null` `offsets` is reported
 * before the transaction-manager and closed checks *(deviation: Java checks
 * those first. Why: the FFI reads the map first. Goes when: the core checks
 * in Java's order)*.
 *
 * @packageDocumentation
 */

export { KafkaProducer } from './kafka_producer';
export { MockProducer } from './mock_producer';
export type { Partitioner } from './partitioner';
export type { Producer } from './producer';
export type { CloseArgs } from './kafka_producer';
export type { ProducerConfigs } from './producer_configs';
export type { Callback } from './callback';
export { ProducerRecord } from './producer_record';
export { RecordMetadata } from './record_metadata';
// BEGIN GENERATED EXPORTS (cargo xtask generate-error-codes; do not edit)
export { BufferExhaustedError } from './buffer_exhausted_error';
export { ProducerConfig } from './producer_config';
// END GENERATED EXPORTS

// tsc's CommonJS output sets `exports.__esModule`: declared, a default import
// under `esModuleInterop` is a compile error rather than `undefined` (import by
// name or `import * as` instead; Node's own ESM default import still works).
export declare const __esModule: true;
