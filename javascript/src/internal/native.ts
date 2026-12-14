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

// Loads the Node-API addon (private) and does its one-time setup: the native
// layer builds its errors and metadata through the JS classes registered
// here, so every module that needs the addon requires this one, and no
// index.ts does any setup.
//
// The addon is `confluent-kafka-javascript.node`, from this machine's
// platform package or else the development build (`native_loader.ts`).

import { join } from 'node:path';

import { debug } from './debug';
import { fromNative } from './errors';
import { loadAddon, platformKey } from './native_loader';
import type { PartitionInfoArgs } from './metadata';
import { warn } from './warn';
import { RecordMetadata } from '../producer/record_metadata';

/** A metric name's fields, as the addon reads them (native/metrics.c, metric_name_to_js). */
interface NativeMetricName {
  name: string;
  group: string;
  description: string;
  // The tags sorted by key.
  tags: Array<[string, string]>;
}

/** A live metrics view the addon owns (native/metrics.c), opaque to JavaScript. */
type MetricsViewHandle = object;

/** A metric taken from a view, which the addon owns (native/metrics.c), opaque to JavaScript. */
type MetricHandle = object;

/** A metric as the view gives it: its name's fields and its handle. */
type NativeMetricEntry = [NativeMetricName, MetricHandle];

/** The counts of native/metrics.c, for the memory tests: the view and metric handles made, and destroyed. */
interface MetricsStats {
  viewsMade: number;
  viewsFreed: number;
  metricsMade: number;
  metricsFreed: number;
}

/** A node's fields, as the addon reads them (native/producer.c, node_to_js). */
interface NativeNode {
  id: number;
  host: string | null;
  port: number;
  rack: string | null;
  isFenced: boolean;
}

/** A partition's fields, as the addon reads them (native/producer.c, partition_info_to_js). */
interface NativePartitionInfo {
  topic: string;
  partition: number;
  leader: NativeNode | null;
  replicas: NativeNode[] | null;
  inSyncReplicas: NativeNode[] | null;
  offlineReplicas: NativeNode[] | null;
}

/** The fields the native layer reads a delivered record's metadata into (native/producer.c). */
interface RecordMetadataFields {
  topic: string;
  partition: number;
  hasOffset: boolean;
  offset: bigint;
  hasTimestamp: boolean;
  timestamp: bigint;
  serializedKeySize: number;
  serializedValueSize: number;
}

/**
 * A mock's consumer group offsets, as the addon reads them (native/producer.c,
 * group_offsets_to_js): [groupId, entries] pairs, each entry topic,
 * partition, offset, leader epoch (-1 for none) and metadata.
 */
type NativeGroupOffsets = Array<[string, Array<[string, number, bigint | null, number?, string?]>]>;

/** A native producer handle (native/producer.c), opaque to JavaScript. */
type ProducerHandle = object;

/** A client's parsed configuration (native/config.c), opaque to JavaScript. */
type ConfigHandle = object;

/** The counts of native/config.c, for the memory tests: the parsed configurations made, and freed. */
interface ConfigStats {
  configsMade: number;
  configsFreed: number;
}

/** The counts of native/headers.c, for the memory tests: the native RecordHeaders the sends made, and destroyed. */
interface HeaderStats {
  made: number;
  freed: number;
}

/** The counts of native/producer.c, for the memory tests: each object or unit made, and freed or given back. */
interface ProducerStats {
  producersMade: number;
  producersFreed: number;
  // The units of a producer struct's `owners`: the handle object, the threadsafe function, each wait and deferral.
  ownerUnitsTaken: number;
  ownerUnitsReleased: number;
  contextsMade: number;
  contextsFreed: number;
  slotsTaken: number;
  slotsReturned: number;
  futuresHeld: number;
  futuresDestroyed: number;
  waitsStarted: number;
  waitsCompleted: number;
  // A callback's Promise awaited: deferred, reported, and its function finalized.
  deferralsMade: number;
  deferralsReported: number;
  deferralsReleased: number;
  bufferRefsTaken: number;
  bufferRefsReleased: number;
  mockRecordsMade: number;
  mockRecordsFreed: number;
  injectedMade: number;
  injectedFreed: number;
  // Every client's destroys the core refused, and those deferred from the handle object's finalizer to the
  // threadsafe function's call_js (native/callback_queue.c, the same counts in every client's stats).
  destroysRefused: number;
  destroysDeferred: number;
  // The callbacks the drains right before a destroy ran.
  lastDrainRan: number;
  // The C implementations of ConsumerGroupMetadata sendOffsetsToTransaction registers, made and freed.
  groupMetadataMade: number;
  groupMetadataFreed: number;
}

/** The counts of native/error.c, for the memory tests: owned errors received, made, freed and given to the core. */
interface ErrorStats {
  owned: number;
  made: number;
  freed: number;
  given: number;
}

/** What a send built, read back from the native record (native/record_spy.c `record_spy_capture`), for the tests. */
interface SpiedRecord {
  topic: string;
  partition: number;
  timestamp: bigint;
  key: Buffer | null;
  value: Buffer | null;
  // The key and value src/ passed the addon, and whether the record's key and value are their memory.
  keyArg: Uint8Array | null;
  valueArg: Uint8Array | null;
  keyInPlace: boolean;
  valueInPlace: boolean;
  headers: [string, Buffer | null][];
}

/** A native consumer handle (native/consumer.c), opaque to JavaScript. */
type ConsumerHandle = object;

/** A partition's records of a poll, as the addon builds them: its topic and partition, then its records. */
type NativePartitionRecords = [string, number, unknown[]];

/**
 * A rebalance listener's method as the addon calls it, with the partitions as
 * `[topic, partition]` pairs: `undefined` once it returned, or a Promise the
 * report waits for, rejecting with what the method threw or rejected with.
 */
type ListenerRun = (pairs: Array<[string, number]>) => Promise<unknown> | undefined;

/**
 * An `OffsetCommitCallback` as the addon calls it, with the offsets as
 * `[topic, partition, offset, leaderEpoch, metadata]` entries and the error or
 * null: `undefined` once it returned, or a Promise the report waits for.
 */
type CommitRun = (entries: NativeNextOffset[], error: Error | null) => Promise<unknown> | undefined;

/** A next offset of a poll, as the addon reads it: topic, partition, offset, leader epoch (-1 for none), metadata. */
type NativeNextOffset = [string, number, bigint, number, string];

/** What the addon builds each record of a poll with (src/consumer/consumer_record.ts `internalCreate`). */
type RecordFactory = (
  topic: string,
  partition: number,
  offset: bigint,
  timestamp: bigint,
  timestampTypeId: number,
  serializedKeySize: number,
  serializedValueSize: number,
  // The record's headers, until its Headers copies them out, or null for none.
  headers: object | null,
  // A Buffer over the batch's memory, or a copy where external buffers are refused.
  key: Buffer | null,
  value: Buffer | null,
  leaderEpoch: number,
  deliveryCount: number,
) => unknown;

/** The counts of native/consumer.c, for the memory tests: each object made, and freed. */
interface ConsumerStats {
  consumersMade: number;
  consumersFreed: number;
  batchesMade: number;
  batchesDestroyed: number;
  // The external buffers over a batch's memory, made and collected.
  buffersMade: number;
  buffersFreed: number;
  // The handles of a record's headers, made and collected.
  sourcesMade: number;
  sourcesFreed: number;
  // The keys and values copied, where external buffers are refused.
  copies: number;
  // Every mock's records and injected errors (native/mock_values.c), made and freed.
  mockRecordsMade: number;
  mockRecordsFreed: number;
  injectedMade: number;
  injectedFreed: number;
  // The rebalance listeners' contexts, made and freed.
  listenersMade: number;
  listenersFreed: number;
  // The commit callbacks' contexts, made and freed.
  commitCallbacksMade: number;
  commitCallbacksFreed: number;
  // The reports that waited for a callback's Promise, made and freed.
  deferralsMade: number;
  deferralsFreed: number;
  // Every client's destroys the core refused, and those deferred from the handle object's finalizer to the
  // threadsafe function's call_js (native/callback_queue.c, the same counts in every client's stats).
  destroysRefused: number;
  destroysDeferred: number;
  // The callbacks the drains right before a destroy ran.
  lastDrainRan: number;
}

/** A native admin client handle (native/admin.c), opaque to JavaScript. */
type AdminHandle = object;

/** The box over an admin RPC's native result (native/admin.c), opaque to JavaScript. */
type AdminResultBox = object;

/** A native MockAdminClient.Builder handle (native/admin.c), opaque to JavaScript. */
type MockAdminBuilderHandle = object;

/** A node's fields as the addon takes them (native/admin.c, admin_node_from_js). */
interface NodeFields {
  id: number;
  host: string | null;
  port: number;
  rack: string | null;
  isFenced: boolean;
}

/** The counts of native/admin.c, for the lifetime tests. */
interface AdminStats {
  adminsMade: number;
  adminsFreed: number;
  resultsMade: number;
  resultsFreed: number;
  futuresMade: number;
  futuresFreed: number;
  waitsStarted: number;
  waitsCompleted: number;
  // Every client's destroys the core refused, and those deferred from the handle object's finalizer to the
  // threadsafe function's call_js (native/callback_queue.c, the same counts in every client's stats).
  destroysRefused: number;
  destroysDeferred: number;
  // The callbacks the drains right before a destroy ran.
  lastDrainRan: number;
}

/**
 * The setters an admin options object ran, in the order they last ran, as
 * `[setter, value]` pairs, or null for Java's null options (the FFI reports
 * it).
 */
type AdminOptionsSetters = Array<[string, unknown]> | null;

// An ACL binding or filter as the addon passes it: [resourceTypeCode, name,
// patternTypeCode, principal, host, operationCode, permissionTypeCode], each
// enum as Java's byte code; a filter's name, principal and host may be null.
type AclFields = [number, string | null, number, string | null, string | null, number, number];

/** The functions the addon registers (native/addon.c). */
interface Native {
  probe(): boolean;
  setFactories(
    error: (fields: unknown) => unknown,
    metadata: (fields: RecordMetadataFields) => RecordMetadata,
    // An error, or a thrown value, the addon has nowhere else to report.
    warn: (error: unknown) => void,
  ): void;
  // True the first time any environment of the process asks.
  previewNoticeDue(): boolean;
  // A consumer's (or a producer's) configuration, parsed from its [key,
  // value] pairs, encodeLikeJava's bytes of each.
  configCreate(consumer: boolean, entries: Array<[Uint8Array, Uint8Array]>): ConfigHandle;
  // The STRING configuration `key`, null for none: `client.id` is the
  // resolved id, generated when it was unset.
  configGetString(handle: ConfigHandle, key: string): string | null;
  // Frees the parsed configuration now; a second call does nothing.
  configFree(handle: ConfigHandle): void;
  // KafkaProducer(config) with NULL serializers, over a producer's parsed
  // configuration, which it borrows.
  producerCreate(config: ConfigHandle): ProducerHandle;
  producerSend(
    handle: ProducerHandle,
    topic: string,
    partition: number,
    // -1n for Java's null.
    timestamp: bigint,
    key: Uint8Array | null,
    // Borrowed, not copied: the addon holds a reference on each until the
    // hand-over (javascript/CLAUDE.md, rule 8).
    value: Uint8Array | null,
    // The record's headers, each key's encodeLikeJava bytes then its value,
    // which the addon copies into a native RecordHeaders for the call, or
    // null for none.
    headers: (Uint8Array | null)[] | null,
    // The slot of the record's native future in the producer's table, which
    // a wait started before the delivery takes, null when the hand-over
    // failed (native/producer.c, the record's future).
    onHandover: (error: unknown, future: number | null) => void,
    // Returns undefined (the callback returned), the text of what it threw,
    // or a Promise of either, settling once the callback's own Promise did:
    // the report waits for it (native/producer.c, send_defer). The metadata
    // is null when the addon could not build it; the error is then the
    // failure, as it is when the delivery's error could not be built, and
    // `partition` the partition of the core's metadata, when it was read.
    onComplete: (
      metadata: RecordMetadata | null,
      error: Error | null,
      partition?: number,
    ) => string | undefined | Promise<string | undefined>,
  ): void;
  producerFlush(handle: ProducerHandle, onComplete: (error: unknown) => void): void;
  // Java's metrics() through kafka_producer_Producer_metrics (no _cb twin):
  // the live view, valid after the producer is destroyed.
  producerMetrics(handle: ProducerHandle): MetricsViewHandle;
  // The view's number of metrics, read now.
  metricsViewSize(view: MetricsViewHandle): number;
  // Whether a metric is registered now under the name (name, group, tags),
  // the tags as [key, value] pairs; Java's equality ignores the description.
  metricsViewHas(view: MetricsViewHandle, name: string, group: string, tags: Array<[string, string]>): boolean;
  // The metric registered now under that name, or null.
  metricsViewGet(view: MetricsViewHandle, name: string, group: string, tags: Array<[string, string]>): NativeMetricEntry | null;
  // The metrics registered now, each taken from the view.
  metricsViewEntries(view: MetricsViewHandle): NativeMetricEntry[];
  // The metric's value, measured now: a double or an int a number, a long a
  // bigint, a string gauge a string.
  metricValue(metric: MetricHandle): number | bigint | string | null;
  // Whether the metric's provider is a Measurable.
  metricIsMeasurable(metric: MetricHandle): boolean;
  // Java's partitionsFor through partitions_for_cb; the partitions' fields
  // as src/common/partition_info.ts's constructor takes them, each node as
  // src/common/node.ts's does. A null topic goes to the core as NULL.
  producerPartitionsFor(
    handle: ProducerHandle,
    topic: string | null,
    onComplete: (error: unknown, partitions: NativePartitionInfo[] | null) => void,
  ): void;
  producerClose(
    handle: ProducerHandle,
    // null when the timeout was left out (Java's close()), else the
    // timeout as it was given, a negative one included.
    timeoutMs: number | bigint | null,
    // closedNow: this close closed the producer (a rejected timeout, or a
    // later close, did not).
    onComplete: (error: unknown, closedNow: boolean) => void,
  ): void;
  producerPump(handle: ProducerHandle): void;
  // Java's initTransactions(), beginTransaction(), commitTransaction() or
  // abortTransaction() through its _cb twin on the producer's view.
  producerTransaction(handle: ProducerHandle, op: 'init' | 'begin' | 'commit' | 'abort', onComplete: (error: unknown) => void): void;
  // Java's sendOffsetsToTransaction through its _cb twin: the offsets as
  // consumerCommitSync takes them, or null, and the group metadata's fields,
  // its strings encodeLikeJava's bytes (undefined for a getter's answer that
  // is no string, refused), registered as a C implementation of
  // ConsumerGroupMetadata, or null; a null goes to the FFI as NULL, which
  // refuses it.
  producerSendOffsetsToTransaction(
    handle: ProducerHandle,
    offsets: Array<[[string | null, number] | null, [bigint, number, string] | null]> | null,
    group: [Uint8Array | undefined, number, Uint8Array | undefined, Uint8Array | null | undefined] | null,
    onComplete: (error: unknown) => void,
  ): void;
  // A native producer handle over the FFI's MockProducer, Java's
  // MockProducer(autoComplete, null, null, null): every producer* function
  // takes it, through its __as_Producer view.
  mockProducerCreate(autoComplete: boolean): ProducerHandle;
  // A mock's send of the app's own record, which the mock keeps: its key and
  // value cross as the FFI's `void *`, never read (native/producer.c,
  // MockRecord). The completions are producerSend's.
  mockProducerSend(
    handle: ProducerHandle,
    topic: string,
    partition: number,
    // -1n for Java's null.
    timestamp: bigint,
    record: object,
    onHandover: (error: unknown, future: number | null) => void,
    onComplete: (
      metadata: RecordMetadata | null,
      error: Error | null,
      partition?: number,
    ) => string | undefined | Promise<string | undefined>,
  ): void;
  // The records the mock holds, the app's own, in send order: all of them
  // since clear() (Java's history()), or, with `uncommitted`, those of the
  // transaction in flight (Java's uncommittedRecords()).
  mockProducerHistory(handle: ProducerHandle, uncommitted: boolean): object[];
  // The offsets of the transaction in flight (Java's uncommittedOffsets()),
  // as [groupId, entries] pairs, each entry as consumerCommitted reads it,
  // or, with `history`, one such array per commit (Java's
  // consumerGroupOffsetsHistory()).
  mockProducerOffsets(handle: ProducerHandle, history: false): NativeGroupOffsets;
  mockProducerOffsets(handle: ProducerHandle, history: true): NativeGroupOffsets[];
  // Java's fenceProducer(): throws the core's error.
  mockProducerFence(handle: ProducerHandle): void;
  mockProducerClear(handle: ProducerHandle): void;
  // Java's public error field of the mock, set to `error` or cleared by null.
  mockProducerSetError(
    handle: ProducerHandle,
    field:
      | 'send'
      | 'flush'
      | 'partitionsFor'
      | 'close'
      | 'initTransaction'
      | 'beginTransaction'
      | 'sendOffsetsToTransaction'
      | 'commitTransaction'
      | 'abortTransaction',
    error: Error | null,
  ): void;
  // Java's errorNext(error), completeNext() for null: whether a send waited.
  mockProducerCompleteNext(handle: ProducerHandle, error: Error | null): boolean;
  // Java's closed(), flushed(), transactionInitialized(),
  // transactionInFlight(), transactionCommitted(), transactionAborted() or
  // sentOffsets(); commitCount() a bigint.
  mockProducerState(
    handle: ProducerHandle,
    which:
      | 'closed'
      | 'flushed'
      | 'transactionInitialized'
      | 'transactionInFlight'
      | 'transactionCommitted'
      | 'transactionAborted'
      | 'sentOffsets',
  ): boolean;
  mockProducerState(handle: ProducerHandle, which: 'commitCount'): bigint;
  // A wait on a record's future through get_cb (timeoutMs null) or
  // get_with_timeout_cb; `done` runs once it completed, from the producer's
  // drain, or inside the call once the producer is destroyed. timedOut: the
  // wait timed out, the error the core's TimeoutError. failed: the answer
  // could not be built, the error the failure, any thrown value.
  recordFutureGet(
    handle: ProducerHandle,
    future: number,
    timeoutMs: number | null,
    done: (metadata: RecordMetadata | null, error: unknown, timedOut: boolean, failed: boolean) => void,
  ): void;
  // KafkaConsumer(config) with NULL deserializers, over a consumer's parsed
  // configuration, which it borrows.
  consumerCreate(config: ConfigHandle): ConsumerHandle;
  // Java's poll(Duration) through poll_cb; each record built by `factory`.
  // timeoutMs as it was given, a negative one included.
  consumerPoll(
    handle: ConsumerHandle,
    timeoutMs: number | bigint,
    factory: RecordFactory,
    done: (error: unknown, partitions: NativePartitionRecords[] | null, nextOffsets: NativeNextOffset[] | null) => void,
  ): void;
  // Java's subscribe(Collection) through subscribe_with_topics_cb, or with
  // `withListener` subscribe(Collection, ConsumerRebalanceListener) through
  // subscribe_with_topics_listener_cb, `runs` the listener's three methods
  // (null for a missing required one, which the FFI refuses), or null for a
  // null listener; a null collection or topic goes to the FFI as NULL.
  consumerSubscribeTopics(
    handle: ConsumerHandle,
    topics: Array<string | null> | null,
    withListener: boolean,
    runs: [ListenerRun | null, ListenerRun | null, ListenerRun] | null,
    done: (error: unknown) => void,
  ): void;
  // Java's subscribe(SubscriptionPattern) through subscribe_with_pattern_cb,
  // or with `withListener` subscribe(SubscriptionPattern,
  // ConsumerRebalanceListener) through subscribe_with_pattern_listener_cb:
  // `given` false for a null pattern, else the pattern's string; `runs` as for
  // consumerSubscribeTopics.
  consumerSubscribePattern(
    handle: ConsumerHandle,
    given: boolean,
    pattern: string | null,
    withListener: boolean,
    runs: [ListenerRun | null, ListenerRun | null, ListenerRun] | null,
    done: (error: unknown) => void,
  ): void;
  // Java's assign, pause and resume of a Collection<TopicPartition>, as
  // [topic, partition] pairs; a null collection or element goes to the FFI as NULL.
  consumerAssign(handle: ConsumerHandle, partitions: Array<[string | null, number] | null> | null, done: (error: unknown) => void): void;
  consumerPause(handle: ConsumerHandle, partitions: Array<[string | null, number] | null> | null, done: (error: unknown) => void): void;
  consumerResume(handle: ConsumerHandle, partitions: Array<[string | null, number] | null> | null, done: (error: unknown) => void): void;
  consumerUnsubscribe(handle: ConsumerHandle, done: (error: unknown) => void): void;
  // Java's commitSync forms through their `_cb` twins: `offsets` as
  // [[topic, partition], [offset, leaderEpoch (-1 for none), metadata]]
  // entries when withOffsets, a null map, key or value going to the FFI as
  // NULL; timeoutMs null for the forms without a timeout.
  consumerCommitSync(
    handle: ConsumerHandle,
    withOffsets: boolean,
    offsets: Array<[[string | null, number] | null, [bigint, number, string] | null]> | null,
    timeoutMs: number | bigint | null,
    done: (error: unknown) => void,
  ): void;
  // Java's commitAsync(), commitAsync(callback) and commitAsync(offsets,
  // callback) (form 0, 1 or 2), settling once the core took the commit:
  // `offsets` as consumerCommitSync's, `run` the callback, null for form 2's
  // null one, which the FFI refuses.
  consumerCommitAsync(
    handle: ConsumerHandle,
    form: number,
    offsets: Array<[[string | null, number] | null, [bigint, number, string] | null]> | null,
    run: CommitRun | null,
    done: (error: unknown) => void,
  ): void;
  // Java's seek(TopicPartition, long), or with withMetadata
  // seek(TopicPartition, OffsetAndMetadata), `offset` then the
  // OffsetAndMetadata's [offset, leaderEpoch (-1 for none), metadata]; a null
  // partition or OffsetAndMetadata goes to the FFI as NULL.
  consumerSeek(
    handle: ConsumerHandle,
    partition: [string | null, number] | null,
    withMetadata: boolean,
    offset: bigint | [bigint, number, string] | null,
    done: (error: unknown) => void,
  ): void;
  consumerSeekToBeginning(
    handle: ConsumerHandle,
    partitions: Array<[string | null, number] | null> | null,
    done: (error: unknown) => void,
  ): void;
  consumerSeekToEnd(handle: ConsumerHandle, partitions: Array<[string | null, number] | null> | null, done: (error: unknown) => void): void;
  // Java's position, timeoutMs null for the form without a timeout.
  consumerPosition(
    handle: ConsumerHandle,
    partition: [string | null, number] | null,
    timeoutMs: number | bigint | null,
    done: (error: unknown, position: bigint | null) => void,
  ): void;
  // Java's committed: each partition's [topic, partition, offset, leaderEpoch
  // (-1 for none), metadata], or [topic, partition, null] for none.
  consumerCommitted(
    handle: ConsumerHandle,
    partitions: Array<[string | null, number] | null> | null,
    timeoutMs: number | bigint | null,
    done: (error: unknown, entries: Array<[string, number, bigint | null, number?, string?]> | null) => void,
  ): void;
  // Java's currentLag: null for an empty OptionalLong.
  consumerCurrentLag(
    handle: ConsumerHandle,
    partition: [string | null, number] | null,
    done: (error: unknown, lag: bigint | null) => void,
  ): void;
  // Java's groupMetadata() through its fallible form: groupId, generationId,
  // memberId and groupInstanceId (null for none).
  consumerGroupMetadata(handle: ConsumerHandle): [string, number, string, string | null];
  // Java's partitionsFor, timeoutMs null for the form without a timeout; a
  // null topic goes to the FFI as NULL.
  consumerPartitionsFor(
    handle: ConsumerHandle,
    topic: string | null,
    timeoutMs: number | bigint | null,
    done: (error: unknown, partitions: NativePartitionInfo[] | null) => void,
  ): void;
  // Java's listTopics: each topic with its partitions.
  consumerListTopics(
    handle: ConsumerHandle,
    timeoutMs: number | bigint | null,
    done: (error: unknown, topics: Array<[string, NativePartitionInfo[]]> | null) => void,
  ): void;
  // Java's offsetsForTimes: [[topic, partition], timestamp] entries, a null
  // map or key going to the FFI as NULL; each answer [topic, partition,
  // offset, timestamp, leaderEpoch (-1 for none)], or [topic, partition, null].
  consumerOffsetsForTimes(
    handle: ConsumerHandle,
    timestampsToSearch: Array<[[string | null, number] | null, bigint]> | null,
    timeoutMs: number | bigint | null,
    done: (error: unknown, entries: Array<[string, number, bigint | null, bigint?, number?]> | null) => void,
  ): void;
  // Java's beginningOffsets and endOffsets: each answer [topic, partition, offset].
  consumerBeginningOffsets(
    handle: ConsumerHandle,
    partitions: Array<[string | null, number] | null> | null,
    timeoutMs: number | bigint | null,
    done: (error: unknown, entries: Array<[string, number, bigint]> | null) => void,
  ): void;
  consumerEndOffsets(
    handle: ConsumerHandle,
    partitions: Array<[string | null, number] | null> | null,
    timeoutMs: number | bigint | null,
    done: (error: unknown, entries: Array<[string, number, bigint]> | null) => void,
  ): void;
  // Java's assignment(), subscription() and paused(), through their fallible forms.
  consumerAssignment(handle: ConsumerHandle): Array<[string, number]>;
  consumerSubscription(handle: ConsumerHandle): string[];
  consumerPaused(handle: ConsumerHandle): Array<[string, number]>;
  consumerWakeup(handle: ConsumerHandle): void;
  // Java's metrics(): the live view, valid after the consumer is destroyed.
  consumerMetrics(handle: ConsumerHandle): MetricsViewHandle;
  // Java's close() (withOptions false), or close(CloseOptions) from its
  // timeout (null: not set) and its operation's name, a null operation for
  // a null option. closedNow: this close closed the consumer.
  consumerClose(
    handle: ConsumerHandle,
    withOptions: boolean,
    timeoutMs: number | bigint | null,
    operation: string | null,
    done: (error: unknown, closedNow: boolean) => void,
  ): void;
  // A consumed record's headers, copied out of the native record: each key a
  // string, each value a Buffer of its own or null.
  consumerRecordHeaders(source: object): Array<[string, Buffer | null]>;
  // The counts of native/consumer.c. Test-only.
  consumerStats(): ConsumerStats;
  // Makes the addon act as if Node-API refused external buffers, as Electron
  // does, for the polls completed from now on. Test-only.
  consumerRefuseExternalBuffers(on: boolean): void;
  // A native consumer handle over the FFI's MockConsumer, Java's
  // MockConsumer(String); a null strategy goes to the FFI as NULL. Every
  // consumer* function takes it, through its __as_Consumer view, and a poll
  // of it returns the records addRecord was given (native/consumer.c).
  mockConsumerCreate(offsetResetStrategy: string | null): ConsumerHandle;
  // Java's rebalance(Collection) and losePartitions(Collection), through their
  // `_cb` twins; a null collection or element goes to the FFI as NULL.
  mockConsumerRebalance(
    handle: ConsumerHandle,
    partitions: Array<[string | null, number] | null> | null,
    done: (error: unknown) => void,
  ): void;
  mockConsumerLosePartitions(
    handle: ConsumerHandle,
    partitions: Array<[string | null, number] | null> | null,
    done: (error: unknown) => void,
  ): void;
  // Java's addRecord of the app's own record, which the addon holds until the
  // mock is destroyed, its key and value crossing as the FFI's `void *`
  // (native/mock_values.c, MockRecord); a null record goes to the FFI as NULL.
  // The C record carries the topic, partition, offset and leader epoch (-1
  // for none).
  mockConsumerAddRecord(
    handle: ConsumerHandle,
    record: object | null,
    topic: string | null,
    partition: number,
    offset: bigint,
    leaderEpoch: number,
  ): void;
  // Java's setMaxPollRecords(long).
  mockConsumerSetMaxPollRecords(handle: ConsumerHandle, maxPollRecords: bigint): void;
  // Java's setPollException or setOffsetsException, cleared by null; the mock
  // throws the very same value.
  mockConsumerSetError(handle: ConsumerHandle, which: 'poll' | 'offsets', error: Error | null): void;
  // Java's updateBeginningOffsets, updateEndOffsets or updateDurationOffsets:
  // [[topic, partition], offset] entries, a null map or key going to the FFI
  // as NULL.
  mockConsumerUpdateOffsets(
    handle: ConsumerHandle,
    which: 'beginning' | 'end' | 'duration',
    newOffsets: Array<[[string | null, number] | null, bigint]> | null,
  ): void;
  // Java's updatePartitions: each partition's fields as partitionsFor answers
  // them (src/internal/metadata.ts), a null topic, list, element or field
  // going to the FFI as NULL.
  mockConsumerUpdatePartitions(handle: ConsumerHandle, topic: string | null, partitions: Array<PartitionInfoArgs | null> | null): void;
  // Java's closed(), scheduleNopPollTask() and lastPollTimeout() (-1n for
  // Java's null).
  mockConsumerClosed(handle: ConsumerHandle): boolean;
  mockConsumerScheduleNopPollTask(handle: ConsumerHandle): void;
  mockConsumerLastPollTimeout(handle: ConsumerHandle): bigint;
  // The counts of native/metrics.c. Test-only.
  metricsStats(): MetricsStats;
  // The counts of native/headers.c. Test-only.
  headerStats(): HeaderStats;
  // The counts of native/config.c. Test-only.
  configStats(): ConfigStats;
  // Admin.create(configs): the configuration's [key, value] pairs,
  // encodeLikeJava's bytes of each.
  adminCreate(entries: Array<[Uint8Array, Uint8Array]> | null): AdminHandle;
  // Admin.close() for a timeoutMs of null, else close(Duration), through the
  // `_cb` twins; closedNow: this close closed the client. The error is the
  // failure to build the answer (native/admin.c, close_on_complete), else null.
  adminClose(handle: AdminHandle, timeoutMs: number | bigint | null, onComplete: (error: unknown, closedNow: boolean) => void): void;
  // The future accessor `name` of a result hands out (its key null, or a
  // string), as its slot in the client's table.
  adminResultFuture(handle: AdminHandle, box: AdminResultBox, name: string, key: unknown): number;
  // The futures of a map accessor, as [key, slot] pairs, each key as the
  // addon reads it.
  adminResultFutures(handle: AdminHandle, box: AdminResultBox, name: string): Array<[unknown, number]> | null;
  // The untimed wait on a future, through get_cb, once: `done` gets its
  // value, converted to plain values, or its error; `failed`: the answer
  // could not be built, the error is the failure (native/admin.c,
  // future_on_wait).
  adminFutureWait(handle: AdminHandle, slot: number, done: (value: unknown, error: unknown, failed: boolean) => void): void;
  // A timed wait through get_with_timeout_cb: timedOut when the wait timed
  // out, the error the core's TimeoutError; the outcome comes from the
  // untimed wait. `failed`: the error could not be built, the error is the
  // failure.
  adminFutureGet(
    handle: AdminHandle,
    slot: number,
    timeoutMs: number,
    done: (error: unknown, timedOut: boolean, failed: boolean) => void,
  ): void;
  // The RPCs: each returns its result's box at once; a null options, and a
  // null collection, map, key, value or element of the call's (null below),
  // is Java's null, which the FFI reports.
  adminDescribeCluster(handle: AdminHandle, options: AdminOptionsSetters): AdminResultBox;
  adminListTopics(handle: AdminHandle, options: AdminOptionsSetters): AdminResultBox;
  // Admin.createTopics: each NewTopic as its fields (NewTopic.internalToNative).
  adminCreateTopics(handle: AdminHandle, newTopics: unknown[] | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.deleteTopics and describeTopics: form 0 for names (Java's
  // Collection<String> form), 1 for a TopicNameCollection, 2 for a
  // TopicIdCollection, the ids as [mostSigBits, leastSigBits], 3 (describe
  // only) for a null TopicCollection.
  adminDeleteTopics(handle: AdminHandle, form: number, items: unknown[] | null, options: AdminOptionsSetters): AdminResultBox;
  adminDescribeTopics(handle: AdminHandle, form: number, items: unknown[] | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.createPartitions: [topic, NewPartitions fields] pairs.
  adminCreatePartitions(
    handle: AdminHandle,
    newPartitions: Array<[string | null, unknown]> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.deleteRecords: [[topic, partition], beforeOffset] pairs.
  adminDeleteRecords(
    handle: AdminHandle,
    recordsToDelete: Array<[[string | null, number] | null, bigint | null]> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.describeConfigs: each resource as [typeId, name] (Java's byte id).
  adminDescribeConfigs(handle: AdminHandle, resources: Array<[number, string] | null> | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.incrementalAlterConfigs: [[typeId, name], [[opId, name, value]]] pairs.
  adminIncrementalAlterConfigs(
    handle: AdminHandle,
    configs: Array<[[number, string] | null, Array<[number, string, string | null] | null> | null]> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.listConfigResources: the types as Java's byte ids (none: every type).
  adminListConfigResources(handle: AdminHandle, typeIds: Array<number | null> | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.describeLogDirs: the broker ids.
  adminDescribeLogDirs(handle: AdminHandle, brokers: Array<number | null> | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.alterReplicaLogDirs: [[topic, partition, brokerId], logDir] pairs.
  adminAlterReplicaLogDirs(
    handle: AdminHandle,
    replicaAssignment: Array<[[string, number, number] | null, string | null]> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.describeReplicaLogDirs: each replica as [topic, partition, brokerId].
  adminDescribeReplicaLogDirs(
    handle: AdminHandle,
    replicas: Array<[string, number, number] | null> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.electLeaders: the election type's ordinal (null: a null type), the
  // partitions as [topic, partition] pairs or null for every partition.
  adminElectLeaders(
    handle: AdminHandle,
    electionType: number | null,
    partitions: Array<[string, number] | null> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.alterPartitionReassignments: [[topic, partition], targetReplicas or
  // null] pairs, null cancelling.
  adminAlterPartitionReassignments(
    handle: AdminHandle,
    reassignments: Array<[[string, number] | null, number[] | null]> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.listPartitionReassignments: the partitions, or null for every one;
  // nullSet: Java's (Set) form given null, which the FFI reports.
  adminListPartitionReassignments(
    handle: AdminHandle,
    partitions: Array<[string, number] | null> | null,
    nullSet: boolean,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.listOffsets: [[topic, partition], spec, timestamp] rows (the spec in
  // the C enum's order), the options from Java's READ_COMMITTED constructor
  // when readCommitted.
  adminListOffsets(
    handle: AdminHandle,
    topicPartitionOffsets: Array<[[string, number] | null, number, bigint]> | null,
    readCommitted: boolean,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.listGroups: the futures `all`, `valid` and `errors`.
  adminListGroups(handle: AdminHandle, options: AdminOptionsSetters): AdminResultBox;
  // Admin.describeConsumerGroups, describeClassicGroups and deleteConsumerGroups:
  // the group ids.
  adminDescribeConsumerGroups(handle: AdminHandle, groupIds: Array<string | null> | null, options: AdminOptionsSetters): AdminResultBox;
  adminDescribeClassicGroups(handle: AdminHandle, groupIds: Array<string | null> | null, options: AdminOptionsSetters): AdminResultBox;
  adminDeleteConsumerGroups(handle: AdminHandle, groupIds: Array<string | null> | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.listConsumerGroupOffsets: the group id (Java's (groupId) form, the
  // specs undefined) or the specs as [groupId, [topic, partition] pairs or
  // null for every partition, whether the spec itself is null].
  adminListConsumerGroupOffsets(
    handle: AdminHandle,
    groupId: string | null,
    groupSpecs: Array<[string | null, Array<[string, number] | null> | null, boolean]> | null | undefined,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.alterConsumerGroupOffsets: [[topic, partition], offset, leaderEpoch
  // (-1: none), metadata] rows, or [[topic, partition], null] for a null value.
  adminAlterConsumerGroupOffsets(
    handle: AdminHandle,
    groupId: string | null,
    offsets: Array<[[string, number] | null, bigint, number, string] | [[string, number] | null, null]> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.deleteConsumerGroupOffsets: [topic, partition] pairs.
  adminDeleteConsumerGroupOffsets(
    handle: AdminHandle,
    groupId: string | null,
    partitions: Array<[string, number] | null> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.removeMembersFromConsumerGroup: the members' group instance ids, or
  // null in removeAll mode.
  adminRemoveMembersFromConsumerGroup(
    handle: AdminHandle,
    groupId: string | null,
    members: Array<string | null> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.createAcls: each binding as [resourceTypeCode, name,
  // patternTypeCode, principal, host, operationCode, permissionTypeCode].
  adminCreateAcls(handle: AdminHandle, acls: Array<AclFields | null> | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.describeAcls: the filter as its seven fields, a name, principal or
  // host null for any.
  adminDescribeAcls(handle: AdminHandle, filter: AclFields | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.deleteAcls: each filter as its seven fields.
  adminDeleteAcls(handle: AdminHandle, filters: Array<AclFields | null> | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.describeClientQuotas: the filter as [strict, [[entityType,
  // matchKind (0 exact, 1 default, 2 any), name | null], ...]].
  adminDescribeClientQuotas(
    handle: AdminHandle,
    filter: [boolean, Array<[string, number, string | null]>] | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.alterClientQuotas: each alteration as [entityEntries, ops], an
  // entity's entries [[entityType, name | null], ...], an op [key, value |
  // null].
  adminAlterClientQuotas(
    handle: AdminHandle,
    entries: Array<[Array<[string, string | null]>, Array<[string, number | null]>] | null> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.describeUserScramCredentials: the users, or null for every user.
  adminDescribeUserScramCredentials(handle: AdminHandle, users: string[] | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.alterUserScramCredentials: an upsertion as [0, user,
  // mechanismType, iterations, password, salt], a deletion as [1, user,
  // mechanismType].
  adminAlterUserScramCredentials(
    handle: AdminHandle,
    alterations: Array<[0, string, number, number, Uint8Array, Uint8Array] | [1, string, number] | null> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.createDelegationToken.
  adminCreateDelegationToken(handle: AdminHandle, options: AdminOptionsSetters): AdminResultBox;
  // Admin.renewDelegationToken: the HMAC, copied during the call.
  adminRenewDelegationToken(handle: AdminHandle, hmac: Uint8Array, options: AdminOptionsSetters): AdminResultBox;
  // Admin.expireDelegationToken: the HMAC, copied during the call.
  adminExpireDelegationToken(handle: AdminHandle, hmac: Uint8Array, options: AdminOptionsSetters): AdminResultBox;
  // Admin.describeDelegationToken.
  adminDescribeDelegationToken(handle: AdminHandle, options: AdminOptionsSetters): AdminResultBox;
  // Admin.describeProducers: the partitions as [topic, partition].
  adminDescribeProducers(
    handle: AdminHandle,
    partitions: Array<[string, number] | null> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.describeTransactions: the transactional ids.
  adminDescribeTransactions(
    handle: AdminHandle,
    transactionalIds: Array<string | null> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.abortTransaction: the spec as [[topic, partition], producerId,
  // producerEpoch, coordinatorEpoch].
  adminAbortTransaction(
    handle: AdminHandle,
    spec: [[string, number] | null, bigint, number, number] | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.forceTerminateTransaction: the transactional id.
  adminForceTerminateTransaction(handle: AdminHandle, transactionalId: string | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.listTransactions.
  adminListTransactions(handle: AdminHandle, options: AdminOptionsSetters): AdminResultBox;
  // Admin.fenceProducers: the transactional ids.
  adminFenceProducers(handle: AdminHandle, transactionalIds: Array<string | null> | null, options: AdminOptionsSetters): AdminResultBox;
  // Admin.describeFeatures.
  adminDescribeFeatures(handle: AdminHandle, options: AdminOptionsSetters): AdminResultBox;
  // Admin.updateFeatures: [feature, [maxVersionLevel, upgradeTypeCode]]
  // pairs; an empty map or a blank feature name throws the core's error.
  adminUpdateFeatures(
    handle: AdminHandle,
    featureUpdates: Array<[string, [number, number] | null]> | null,
    options: AdminOptionsSetters,
  ): AdminResultBox;
  // Admin.unregisterController: the controller id.
  adminUnregisterController(handle: AdminHandle, controllerId: number, options: AdminOptionsSetters): AdminResultBox;
  // Java's MockAdminClient() (no argument) or MockAdminClient(brokers,
  // controller).
  mockAdminCreate(...args: [] | [brokers: Array<NodeFields | null> | null, controller: NodeFields | null]): AdminHandle;
  // Java's MockAdminClient.controller(Node) and timeoutNextRequest(int).
  mockAdminController(handle: AdminHandle, node: NodeFields | null): void;
  mockAdminTimeoutNextRequest(handle: AdminHandle, numberOfRequests: number): void;
  // Java's MockAdminClient.addTopic(internal, name, partitions, configs),
  // markTopicForDeletion(name) and setFetchesRemainingUntilVisible(topicName, n).
  mockAdminAddTopic(
    handle: AdminHandle,
    internal: boolean,
    name: string | null,
    partitions: unknown[] | null,
    configs: Array<[string, string | null]> | null,
  ): void;
  mockAdminMarkTopicForDeletion(handle: AdminHandle, name: string | null): void;
  mockAdminSetFetchesRemainingUntilVisible(handle: AdminHandle, topicName: string | null, fetchesRemainingUntilVisible: number): void;
  // Java's MockAdminClient.updateEndOffsets (end) or updateBeginningOffsets:
  // [[topic, partition], offset] pairs.
  mockAdminUpdateOffsets(handle: AdminHandle, end: boolean, newOffsets: Array<[[string, number] | null, bigint]> | null): void;
  // Java's MockAdminClient.updateConsumerGroupOffsets: [[topic, partition], offset] pairs.
  mockAdminUpdateConsumerGroupOffsets(handle: AdminHandle, newOffsets: Array<[[string, number] | null, bigint]> | null): void;
  // Java's new MockAdminClient.Builder(), its setters, run at once, and build().
  mockAdminBuilderNew(): MockAdminBuilderHandle;
  mockAdminBuilderSet(builder: MockAdminBuilderHandle, setter: string, value: unknown): void;
  mockAdminBuilderBuild(builder: MockAdminBuilderHandle): AdminHandle;
  // The counts of native/admin.c. Test-only.
  adminStats(): AdminStats;
  // The counts of native/producer.c. Test-only.
  producerStats(): ProducerStats;
  // Whether a send refused with the error the core makes with `message`
  // (kind 'illegalStateError' an IllegalStateError, 'kafkaError' a bare KafkaError)
  // still owes its delivery callback, as native/producer.c reads it. Test-only.
  handoverOwesCallback(kind: 'illegalStateError' | 'kafkaError', message: string): boolean;
  // The counts of native/error.c. Test-only.
  errorStats(): ErrorStats;
  // Arms `times` (1 when left out) more failures of `step` of the addon, each
  // failing the next run of its site as its Node-API call failing would.
  // Test-only.
  faultNext(
    step:
      'notify' | 'metadata' | 'error' | 'slot' | 'partitions' | 'close' | 'enqueue' | 'value' | 'failure' | 'drain' | 'lastdrain' | 'defer',
    times?: number,
  ): undefined;
  // Disarms every step, and returns the failures still armed, a name each. Test-only.
  faultNext(step: null): string[];
  // The records the sends built since the last call; arms the capture again for `arm`. Test-only.
  recordSpy(arm: boolean): SpiedRecord[];
}

// Loads an addon instance of this copy of the package's own: process.dlopen
// with a module object of its own, not require(), whose cache hands every copy
// that resolves the same .node file (two versions in node_modules sharing one
// platform package) the one instance. The factories registered below are an
// instance's, so this copy's producers build this copy's errors and
// RecordMetadata, as each copy of Java's kafka-clients, loaded by a class
// loader of its own, throws its own classes. The file is resolved as require()
// resolves it.
function loadOwnInstance(id: string): unknown {
  const addonModule = { exports: {} };
  process.dlopen(addonModule, require.resolve(id));
  return addonModule.exports;
}

// This module is dist/internal/native.js, and dist/ is beside native/ in the
// checkout, so the development build is <dist>/../native/build/Release/.
const loaded = loadAddon(loadOwnInstance, platformKey(process), join(__dirname, '..', '..'));
const native = loaded.addon as Native;
debug('addon loaded from %s', loaded.path);

// An error the addon has nowhere else to report (a failed report to the core,
// an error freeing a handle, a throw from the binding's own JS while a
// callback queue drains) goes to process.emitWarning (`warn`). The native
// layer builds RecordMetadata through its library-only factory.
native.setFactories(
  (fields) => fromNative(fields),
  (fields) => RecordMetadata.internalCreate(fields),
  warn,
);

export = native;
