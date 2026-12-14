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

// Java's Producer interface, with the members KafkaProducer translates
// (javascript/CLAUDE.md, JavaScript Binding Conventions, Class family). Java's
// Producer has no static member, so it has no runtime object.
//
// Left out, as on KafkaProducer (the producer package's documentation, in
// index.ts), for want of an FFI entry point: registerMetricForSubscription,
// unregisterMetricFromSubscription and clientInstanceId.

import type { KafkaFuture } from '../common/kafka_future';
import type { Metric } from '../common/metric';
import type { MetricNameMap } from '../common/metric_name_map';
import type { PartitionInfo } from '../common/partition_info';
import type { Duration } from '../duration';
import type { TopicPartitionMap } from '../common/topic_partition_map';
import type { ConsumerGroupMetadata } from '../consumer/consumer_group_metadata';
import type { OffsetAndMetadata } from '../consumer/offset_and_metadata';
import type { Callback } from './callback';
import type { CloseArgs } from './kafka_producer';
import type { ProducerRecord } from './producer_record';
import type { RecordMetadata } from './record_metadata';

/**
 * The interface for the `KafkaProducer`.
 *
 * @typeParam K - the type of the keys the producer's key serializer takes
 * @typeParam V - the type of the values the producer's value serializer takes
 *
 * @see KafkaProducer
 */
export interface Producer<K = Uint8Array, V = Uint8Array> {
  /**
   * Needs to be called before any other methods when the `transactional.id`
   * is set in the configuration. This method does the following:
   *
   * 1. Ensures any transactions initiated by previous instances of the
   *    producer with the same `transactional.id` are completed. If the
   *    previous instance had failed with a transaction in progress, it will
   *    be aborted. If the last transaction had begun completion, but not yet
   *    finished, this method awaits its completion.
   * 2. Gets the internal producer id and epoch, used in all future
   *    transactional messages issued by the producer.
   *
   * Note that this method will raise `TimeoutError` if the transactional state
   * cannot be initialized before expiration of `max.block.ms`. It is safe to
   * retry, but once the transactional state has been successfully
   * initialized, this method should no longer be used.
   *
   * @returns resolving once the transactional state is initialized
   * @throws `IllegalStateError` rejects with it if no `transactional.id` has
   *   been configured
   * @throws `UnsupportedVersionError` rejects with it, a fatal error indicating
   *   the broker does not support transactions (i.e. if its version is lower
   *   than 0.11.0.0)
   * @throws `AuthorizationError` rejects with it, an error indicating that the
   *   configured transactional.id is not authorized, or the idempotent
   *   producer id is unavailable. See the error for more details. User may
   *   retry this function call after fixing the permission.
   * @throws `KafkaError` rejects with it if the producer has encountered a
   *   previous fatal error or for any other unexpected error, or inside a
   *   send callback of the same `KafkaProducer`
   * @throws `TimeoutError` rejects with it if the time taken for initialize the
   *   transaction has surpassed `max.block.ms`.
   * @throws `InterruptError` rejects with it if the thread is interrupted while
   *   blocked
   * @throws `IllegalArgumentError` rejects with it when it is given an
   *   argument
   * @throws `TypeError` rejects with it when it is given `undefined`
   *
   * @remarks Calls made while another transaction call is pending reject
   * with `ConcurrentModificationError` "Transactional methods of
   * KafkaProducer are not safe for concurrent access." *(deviation: Java's
   * same call shares the pending result; another throws `IllegalStateError`.
   * Why: the core's answer. Goes when: the FFI answers as Java does.)* In a
   * send callback the core delivers, until it has reported, after its
   * `await`s too, each transaction call of that `KafkaProducer` rejects at
   * once with a `KafkaError` *(deviation: Java's blocks until
   * `max.block.ms`. Why: an awaited commit there never settles. Goes when:
   * never.)*
   */
  initTransactions(): Promise<void>;

  /**
   * Should be called before the start of each new transaction. Note that
   * prior to the first invocation of this method, you must invoke
   * `initTransactions()` exactly one time.
   *
   * @returns resolving once the transaction has begun
   * @throws `IllegalStateError` rejects with it if no `transactional.id` has
   *   been configured or if `initTransactions()` has not yet been invoked
   * @throws `ProducerFencedError` rejects with it if another producer with the
   *   same transactional.id is active
   * @throws `InvalidProducerEpochError` rejects with it if the producer has
   *   attempted to produce with an old epoch to the partition leader. See the
   *   error for more details
   * @throws `UnsupportedVersionError` rejects with it, a fatal error
   *   indicating the broker does not support transactions (i.e. if its
   *   version is lower than 0.11.0.0)
   * @throws `AuthorizationError` rejects with it, a fatal error indicating
   *   that the configured `transactional.id` is not authorized. See the error
   *   for more details
   * @throws `KafkaError` rejects with it if the producer has encountered a
   *   previous fatal error or for any other unexpected error
   * @throws `IllegalArgumentError` rejects with it when it is given an
   *   argument
   * @throws `TypeError` rejects with it when it is given `undefined`
   *
   * @remarks *(deviation, as in Python: Java's returns at once. Why: it is
   * ordered after the sends already accepted.)* At the same time as another
   * transaction call it is refused as `initTransactions()` says, and in a
   * send callback it rejects at once *(deviation: Java's succeeds)*.
   */
  beginTransaction(): Promise<void>;

  /**
   * Sends a list of specified offsets to the consumer group coordinator, and
   * also marks those offsets as part of the current transaction. These
   * offsets will be considered committed only if the transaction is
   * committed successfully. The committed offset should be the next message
   * your application will consume, i.e. `nextRecordToBeProcessed.offset`
   * (or `ConsumerRecords.nextOffsets()`). You should also add the leader
   * epoch as commit metadata, which can be obtained from
   * `record.leaderEpoch` or `ConsumerRecords.nextOffsets()`.
   *
   * This method should be used when you need to batch consumed and produced
   * messages together, typically in a consume-transform-produce pattern.
   * Thus, the specified `groupMetadata` should be extracted from the used
   * consumer via `KafkaConsumer.groupMetadata()` to leverage consumer group
   * metadata. The full set of consumer group metadata it returns requires the
   * brokers to be on version 2.5 or newer to understand.
   *
   * This method waits until the request has been received and acknowledged
   * by the consumer group coordinator; but the offsets are not considered as
   * committed until the transaction itself is successfully committed later
   * (via the `commitTransaction()` call).
   *
   * Note, that the consumer should have `enable.auto.commit=false` and should
   * also not commit offsets manually (via `commitSync` or `commitAsync`).
   * This method will raise `TimeoutError` if the producer cannot resolve the
   * metadata for the topics in `offsets` and send the offsets before
   * expiration of `max.block.ms`.
   *
   * @param options - the offsets, and the consumer group metadata
   * @returns resolving once the coordinator acknowledged the offsets
   * @throws `IllegalStateError` rejects with it if no transactional.id has
   *   been configured or no transaction has been started.
   * @throws `ProducerFencedError` rejects with it, a fatal error indicating
   *   another producer with the same transactional.id is active
   * @throws `UnsupportedVersionError` rejects with it, a fatal error
   *   indicating the broker does not support transactions (i.e. if its
   *   version is lower than 0.11.0.0) or the broker doesn't support the
   *   latest version of transactional API with all consumer group metadata
   *   (i.e. if its version is lower than 2.5.0).
   * @throws `UnsupportedForMessageFormatError` rejects with it, a fatal error
   *   indicating the message format used for the offsets topic on the broker
   *   does not support transactions
   * @throws `AuthorizationError` rejects with it, a fatal error indicating
   *   that the configured transactional.id is not authorized, or the consumer
   *   group id is not authorized.
   * @throws `CommitFailedError` rejects with it if the commit failed and cannot
   *   be retried (e.g. if the consumer has been kicked out of the group).
   *   Users should handle this by aborting the transaction.
   * @throws `FencedInstanceIdError` rejects with it if this producer instance
   *   gets fenced by broker due to a mis-configured consumer instance id
   *   within group metadata.
   * @throws `InvalidProducerEpochError` rejects with it if the producer has
   *   attempted to produce with an old epoch to the partition leader. See the
   *   error for more details
   * @throws `KafkaError` rejects with it if the producer has encountered a
   *   previous fatal or abortable error, or for any other unexpected error
   * @throws `TimeoutError` rejects with it if the combined time taken for
   *   resolving topic metadata and sending the offsets has surpassed
   *   `max.block.ms`.
   * @throws `InterruptError` rejects with it if the thread is interrupted while
   *   blocked
   * @throws `BootstrapResolutionError` rejects with it if DNS resolution of the
   *   bootstrap servers fails within `bootstrap.resolve.timeout.ms`
   * @throws `IllegalArgumentError` rejects with it when the given parameters
   *   are not `{offsets, groupMetadata}`, or `groupMetadata` is null
   *   ("Consumer group metadata could not be null", the core's)
   * @throws `TypeError` rejects with it when `offsets` is not a
   *   `TopicPartitionMap` of `OffsetAndMetadata`, `groupMetadata` not a
   *   `ConsumerGroupMetadata`, a parameter is `undefined`, or a topic or the
   *   metadata holds a null byte
   *
   * @remarks It is refused as `initTransactions()` says, at the same time as
   * another transaction call or in a send callback. Any
   * `ConsumerGroupMetadata` is taken, a `MockConsumer`'s too, as in Java.
   */
  sendOffsetsToTransaction(options: {
    /**
     * The offsets to commit: the next message your application will consume
     * for each partition.
     */
    offsets: TopicPartitionMap<OffsetAndMetadata>;
    /** The consumer group metadata, from the consumer's `groupMetadata()`. */
    groupMetadata: ConsumerGroupMetadata;
  }): Promise<void>;

  /**
   * Commits the ongoing transaction. This method will flush any unsent
   * records before actually committing the transaction.
   *
   * Further, if any of the `send()` calls which were part of the transaction
   * hit irrecoverable errors, this method will throw the last received error
   * immediately and the transaction will not be committed. So all `send()`
   * calls in a transaction must succeed in order for this method to succeed.
   *
   * If the transaction is committed successfully and this method returns
   * without throwing an error, it is guaranteed that all callbacks for
   * records in the transaction will have been invoked and completed. Note
   * that errors thrown by callbacks are ignored; the producer proceeds to
   * commit the transaction in any case.
   *
   * Note that this method will raise `TimeoutError` if the transaction cannot
   * be committed before expiration of `max.block.ms`, but this does not mean
   * the request did not actually reach the broker. In fact, it only indicates
   * that we cannot get the acknowledgement response in time, so it's up to
   * the application's logic to decide how to handle timeouts. It is safe to
   * retry, but it is not possible to attempt a different operation (such as
   * `abortTransaction()`) since the commit may already be in the progress of
   * completing. If not retrying, the only option is to close the producer.
   *
   * @returns resolving once the transaction is committed
   * @throws `IllegalStateError` rejects with it if no transactional.id has
   *   been configured or no transaction has been started
   * @throws `ProducerFencedError` rejects with it, a fatal error indicating
   *   another producer with the same transactional.id is active
   * @throws `UnsupportedVersionError` rejects with it, a fatal error
   *   indicating the broker does not support transactions (i.e. if its
   *   version is lower than 0.11.0.0)
   * @throws `AuthorizationError` rejects with it, a fatal error indicating
   *   that the configured transactional.id is not authorized. See the error
   *   for more details
   * @throws `InvalidProducerEpochError` rejects with it if the producer has
   *   attempted to produce with an old epoch to the partition leader. See the
   *   error for more details
   * @throws `KafkaError` rejects with it if the producer has encountered a
   *   previous fatal or abortable error, or for any other unexpected error
   * @throws `TimeoutError` rejects with it if the time taken for committing
   *   the transaction has surpassed `max.block.ms`.
   * @throws `InterruptError` rejects with it if the thread is interrupted while
   *   blocked
   * @throws `IllegalArgumentError` rejects with it when it is given an
   *   argument
   * @throws `TypeError` rejects with it when it is given `undefined`
   *
   * @remarks A send is part of the transaction once its `send()` Promise has
   * resolved. `commitTransaction()` waits for its delivery, so there's no
   * need to await `future.get()` first. A send whose Promise hasn't resolved
   * yet may be left out. It is refused as `initTransactions()` says, at the
   * same time as another transaction call or in a send callback. Once it has
   * succeeded, it waits for the callbacks with no time limit, and a call made
   * meanwhile is not refused *(deviation: Java's times out after
   * `max.block.ms`. Why: the core waits for every earlier callback's report.
   * Goes when: the core bounds that wait by `max.block.ms`.)*
   */
  commitTransaction(): Promise<void>;

  /**
   * Aborts the ongoing transaction. Any unflushed produce messages will be
   * aborted when this call is made. This call will throw an error immediately
   * if any prior `send()` calls failed with a `ProducerFencedError` or an
   * instance of `AuthorizationError`.
   *
   * Note that this method will raise `TimeoutError` if the transaction cannot
   * be aborted before expiration of `max.block.ms`, but this does not mean the
   * request did not actually reach the broker. In fact, it only indicates
   * that we cannot get the acknowledgement response in time, so it's up to
   * the application's logic to decide how to handle timeouts. It is safe to
   * retry, but it is not possible to attempt a different operation (such as
   * `commitTransaction()`) since the abort may already be in the progress of
   * completing. If not retrying, the only option is to close the producer.
   *
   * @returns resolving once the transaction is aborted
   * @throws `IllegalStateError` rejects with it if no transactional.id has
   *   been configured or no transaction has been started
   * @throws `ProducerFencedError` rejects with it, a fatal error indicating
   *   another producer with the same transactional.id is active
   * @throws `InvalidProducerEpochError` rejects with it if the producer has
   *   attempted to produce with an old epoch to the partition leader. See the
   *   error for more details
   * @throws `UnsupportedVersionError` rejects with it, a fatal error
   *   indicating the broker does not support transactions (i.e. if its
   *   version is lower than 0.11.0.0)
   * @throws `AuthorizationError` rejects with it, a fatal error indicating
   *   that the configured transactional.id is not authorized. See the error
   *   for more details
   * @throws `KafkaError` rejects with it if the producer has encountered a
   *   previous fatal error or for any other unexpected error
   * @throws `TimeoutError` rejects with it if the time taken for aborting the
   *   transaction has surpassed `max.block.ms`.
   * @throws `InterruptError` rejects with it if the thread is interrupted while
   *   blocked
   * @throws `IllegalArgumentError` rejects with it when it is given an
   *   argument
   * @throws `TypeError` rejects with it when it is given `undefined`
   *
   * @remarks It is refused as `initTransactions()` says, at the same time as
   * another transaction call or in a send callback. Once it has succeeded, it
   * waits for the callbacks as `commitTransaction()` does, with no time limit
   * *(deviation, as for `commitTransaction()`)*.
   */
  abortTransaction(): Promise<void>;

  /**
   * Asynchronously send a record to a topic and invoke the provided callback
   * when the send has been acknowledged.
   *
   * The send is asynchronous: the returned Promise resolves once the record
   * has been stored in the buffer of records waiting to be sent, with the
   * future of the record's metadata. This allows sending many records in
   * parallel without blocking to wait for the response after each one.
   *
   * @param options - the record, and the callback to execute when it has
   *   been acknowledged
   * @returns resolving at hand-over to the future of the record's metadata,
   *   rejecting with the error Java's send() would throw
   * @throws `IllegalStateError` rejects with it when the producer is closed,
   *   the core's error with Java's message
   * @throws `IllegalArgumentError` rejects with it when the given parameters
   *   are not `{record}` or `{record, callback}`, or a bare value is not a
   *   ProducerRecord
   * @throws `TypeError` rejects with it when `record` is null or not a
   *   ProducerRecord, `callback` not a function, a parameter is `undefined`,
   *   a serializer returns neither a Uint8Array nor null, a key or value
   *   sent without a serializer is neither bytes nor null (a string
   *   included: it needs `new StringSerializer()`), or the
   *   topic or a header key holds a null byte, which the C ABI would
   *   read as the end of the string
   * @throws `InterruptError` rejects with it if the thread is interrupted while
   *   blocked
   * @throws `SerializationError` rejects with it if the key or value are not
   *   valid objects given the configured serializers: a serializer's
   *   `TypeError`, Java's `ClassCastException`, becomes one, "Can't convert
   *   key of class <class> to class <serializer> specified in
   *   key.serializer" (or the value's), the `TypeError` its `cause`
   * @throws `BootstrapResolutionError` rejects with it if DNS resolution of the
   *   bootstrap servers fails within `bootstrap.resolve.timeout.ms`
   * @throws `KafkaError` rejects with it if a Kafka related error occurs that
   *   does not belong to the public API errors
   *
   * @remarks Java's blocking `send()` returning a `Future` is two steps here:
   *
   * 1. The returned Promise resolves once the record has been handed to the
   *    producer (where Java's `send()` returns: at once, or after waiting up
   *    to `max.block.ms` for metadata or buffer memory), with a
   *    {@link KafkaFuture} of the record's metadata. It rejects with the error
   *    Java's `send()` would throw (a closed producer, a bootstrap resolution
   *    failure, ...); such an error never reaches the callback.
   * 2. The future's `get()` resolves to the RecordMetadata assigned to the
   *    record once the record is acknowledged, or rejects with an
   *    `ExecutionError` whose `cause` is the error the delivery failed with,
   *    as Java's `get()` throws. The callback, when given, runs first, on the
   *    JS thread, and receives the error itself; a callback that returns a
   *    Promise is awaited before the future completes. Callbacks run one at a
   *    time, in the order their records complete, as Java's do: a later
   *    record's callback waits until an earlier one's Promise settled. A
   *    future whose `get()` is never called raises no unhandled rejection.
   *
   * Ordering is the caller's: records from code that awaits each `send()`
   * before the next reach the producer in that order (so records to one
   * partition are appended in that order) and are covered by a following
   * `flush()` or `close()`. Sends that are not awaited one by one (e.g. under
   * `Promise.all`) are concurrent, like Java `send()` calls on several
   * threads: there is no order between them, and a `flush()` or `close()`
   * started before they resolved does not wait for them.
   *
   * A loop awaiting sends the producer takes at once still lets the event loop
   * run: after 1000 such sends in a row, such sends resolve only after one
   * event-loop turn, whichever of them is awaited (their records are handed
   * over at once all the same), and every 64th runs the delivery callbacks
   * already due before handing its record over, so a callback may run inside
   * a `send()` call.
   *
   * The serializers run inside the call, key then value, on the record's
   * key and value (null included) with its topic and headers; one returning
   * a Promise is awaited before the hand-over, so sends that are not awaited
   * one by one may then reach the producer out of call order (`await
   * send()` keeps it).
   *
   * What a serializer throws, or its Promise rejects with, is answered as
   * Java's `doSend` answers it. An `ApiError` does not reject: the callback
   * runs once, inside the call, with the error and Java's failure metadata
   * (the record's topic, its partition or -1, and -1 for the offset,
   * timestamp and sizes), and the Promise resolves to a done future failed
   * with it, whose `get()` rejects with an `ExecutionError` around it. What
   * that callback throws, or its Promise rejects with, rejects the send
   * instead, as Java's `onCompletion` throws out of `send()`. A `TypeError`,
   * or a built-in serializer's `SerializationError` for a value of another
   * type, rejects as a `SerializationError` (above); any other error rejects as
   * it is. The message names classes as JavaScript does: a value's
   * constructor (`Buffer`), a primitive's wrapper (`String`), `null` for
   * null, or a serializer's class (`StringSerializer`). *(deviation: Java writes fully qualified Java
   * names, and a null key there throws NullPointerException. Why: JavaScript
   * has no class names of that form.)* *(deviation: no failure `send()`
   * reports, a serializer's included, is counted in the producer's
   * `record-error-rate` or `record-error-total`, which Java's `doSend`
   * records for an `ApiException` or a `KafkaException`. Why: the core's
   * `send()` records no error in that sensor, and a serializer's failure is
   * answered in JavaScript, before the core. Goes when: the core records its
   * `send()`'s errors, and, for a serializer's, the FFI can record one: the
   * producer hands out no handle to its `errors` sensor.)*
   *
   * The client reads a `Buffer` or `Uint8Array` key or value after `send()`
   * returns. Don't write to it, transfer it or resize it until the Promise
   * from `send()` settles; awaiting `send()` is enough. A serializer must
   * return a new Buffer for each record. If other workers share the Buffer's
   * memory, they mustn't write to it until then either. What a serializer
   * returns is read the same way, until the Promise from `send()` settles.
   * *(deviation: Java copies the bytes inside `send()`. Why: it saves a
   * memory copy of each Buffer, as the Python binding does.)* Header values
   * are copied during the call. Without a serializer, a key or value is
   * bytes or null: a string rejects with a `TypeError` pointing to
   * `new StringSerializer()`. The record's
   * headers become read-only once the serializers have run: a later `add` or
   * `remove` throws `IllegalStateError` "RecordHeaders has been closed.".
   * *(deviation, as in Python: Java's `send()` makes them read-only only
   * after its metadata wait. Why: the serializers run in JavaScript before
   * the record reaches the core.)*
   *
   * Every failure rejects the returned Promise, an argument check's and the
   * closed producer's included: `send()` never throws. *(deviation: on a
   * closed producer the record is checked and converted before the core's
   * closed error, where Java checks the closed producer before it
   * serializes. Why: the binding keeps no state, and the conversion runs in
   * JavaScript before the call reaches the core.)*
   *
   * Inside a `KafkaProducer`'s callback, until it has reported, after its
   * `await`s too, `flush()` of the same producer is refused, as Java's
   * throws, and `close()` does not wait: it warns and closes as
   * `close({ timeout: 0 })`, as Java's does, failing the records still
   * pending with "Producer is closed forcefully.". Awaiting the future of the
   * callback's own record or of a record sent later can hang there, as it
   * completes only once its callback ran. A callback Promise that never
   * settles has no time limit: it holds its record's future, the callbacks of
   * the records after it, `flush()` and `close()`, `close({ timeout })`
   * included. A callback that runs later has the async context of the code
   * that runs it: bind with `AsyncResource.bind`, at `send()`, the work it
   * calls that needs the caller's.
   */
  send(options: {
    /** The record to send. */
    record: ProducerRecord<K, V>;
    /**
     * A user-supplied callback to execute when the record has been
     * acknowledged by the server (null indicates no callback).
     */
    callback: Callback | null;
  }): Promise<KafkaFuture<RecordMetadata>>;
  /**
   * Asynchronously send a record to a topic, Java's `send(record)`: the same
   * as `send({ record, callback: null })`.
   *
   * @param options - the record
   * @returns resolving at hand-over to the future of the record's metadata,
   *   rejecting with the error Java's send() would throw
   */
  send(options: {
    /** The record to send. */
    record: ProducerRecord<K, V>;
    callback?: never;
  }): Promise<KafkaFuture<RecordMetadata>>;
  /**
   * Asynchronously send a record to a topic: the record on its own, the same
   * as `send({record})`, Java's `send(record)`.
   *
   * @param record - The record to send
   * @returns resolving at hand-over to the future of the record's metadata,
   *   rejecting with the error Java's send() would throw
   */
  send(record: ProducerRecord<K, V>): Promise<KafkaFuture<RecordMetadata>>;

  /**
   * Invoking this method makes all buffered records immediately available to
   * send and resolves once the requests associated with these records
   * complete and their callbacks ran. The records are those whose `send()`
   * had resolved before `flush()` was called: their futures are all done when
   * it resolves.
   *
   * Do not call it from a callback. From a `KafkaProducer`'s own callback,
   * until the callback has reported, after its `await`s too, it rejects, as
   * Java's flush() throws there.
   *
   * @returns resolving once the records sent before it completed
   * @throws `IllegalArgumentError` rejects with it when it is given an
   *   argument: Java's flush() takes none
   * @throws `TypeError` rejects with it when it is given `undefined`
   * @throws `InterruptError` rejects with it if the thread is interrupted while
   *   blocked
   * @throws `KafkaError` rejects with it if the method is invoked inside a
   *   `send` callback
   *
   * @remarks A callback that returned a Promise counts as run once it
   * settled, so a callback's Promise must not wait for this flush. On a
   * closed producer it does what the core does.
   */
  flush(): Promise<void>;

  /**
   * Get the partition metadata for the given topic. This can be used for
   * custom partitioning.
   *
   * This will attempt to refresh metadata until it finds the topic in it, or
   * the configured `max.block.ms` expires.
   *
   * @param options - the topic
   * @returns resolving to the topic's partitions, a new array
   * @throws `AuthenticationError` rejects with it if authentication fails.
   *   See the error for more details
   * @throws `AuthorizationError` rejects with it if not authorized to the
   *   specified topic. See the error for more details
   * @throws `InterruptError` rejects with it if the thread is interrupted
   *   while blocked
   * @throws `TimeoutError` rejects with it if the topic cannot be found in
   *   metadata within `max.block.ms`
   * @throws `BootstrapResolutionError` rejects with it if DNS resolution of
   *   the bootstrap servers fails within `bootstrap.resolve.timeout.ms`
   * @throws `KafkaError` rejects with it for all Kafka-related errors,
   *   including the case where this method is called after producer close
   * @throws `IllegalArgumentError` rejects with it when the given parameters
   *   are not `{topic}`
   * @throws `TypeError` rejects with it when `topic` is null ("topic cannot be
   *   null", the core's), `undefined` or not a string
   *
   * @remarks Java's blocking call returns a Promise here, and Java's `List`
   * an array.
   */
  partitionsFor(options: {
    /** The topic to get partition metadata for. */
    topic: string;
  }): Promise<PartitionInfo[]>;
  /**
   * Get the partition metadata for the given topic: the topic on its own,
   * the same as `partitionsFor({topic})`.
   *
   * @param topic - The topic to get partition metadata for
   * @returns resolving to the topic's partitions
   */
  partitionsFor(topic: string): Promise<PartitionInfo[]>;

  /**
   * Get the full set of internal metrics maintained by the producer.
   *
   * @returns the producer's metrics, by name
   * @throws `TypeError` when it is given an argument
   *
   * The returned map is an unmodifiable live view of the metrics. Changes to
   * the underlying metrics will be reflected in the returned map.
   *
   * @remarks A `MetricNameMap` of `KafkaMetric`s, read when asked: its keys
   * and size at each call, and each metric's value at each `metricValue()`.
   * It answers after `close()` too.
   */
  metrics(): MetricNameMap<Metric>;

  /**
   * Close this producer. This method blocks until all previously sent
   * requests complete. This method is equivalent to
   * `close({ timeout: Infinity })`.
   *
   * **If `close()` is called from a `Callback`, a warning message will be
   * logged and `close({ timeout: 0 })` will be called instead.** We do this
   * because the producer would otherwise wait for the callback it is called
   * from and block forever.
   *
   * @returns resolving once the producer is closed
   * @throws `InterruptError` rejects with it if the thread is interrupted while
   *   blocked
   * @throws `KafkaError` rejects with it if an unexpected error occurs while
   *   trying to close the client; this error should be treated as fatal and
   *   indicate the client is no longer usable
   * @throws `TypeError` rejects with it when it is given `undefined`
   *
   * @remarks It waits for the records whose `send()` had resolved, and their
   * callbacks' Promises; it never throws. Close every producer: one keeps Node
   * running until closed or collected. In a callback it resolves at once,
   * after an `await` too.
   */
  close(): Promise<void>;
  /**
   * This method waits up to `timeout` for the producer to complete the
   * sending of all incomplete requests. If the producer is unable to complete
   * all requests before the timeout expires, this method will fail any unsent
   * and unacknowledged records immediately. A timeout of zero means do not
   * wait for pending send requests to complete.
   *
   * If invoked from within a `Callback` this method will not block and will
   * be equivalent to `close({ timeout: 0 })`. This is done since no further
   * sending will happen while the callback blocks the producer.
   *
   * @param options - the timeout
   * @returns resolving once the producer is closed
   * @throws `IllegalArgumentError` rejects with it if the `timeout` is
   *   negative, or if the given parameters are not `{}` or `{timeout}`, or a
   *   bare value is neither a number nor a `Temporal.Duration`
   * @throws `TypeError` rejects with it when `timeout` is null ("timeout must
   *   not be null"), `undefined`, or neither a number nor a
   *   `Temporal.Duration`
   * @throws `RangeError` rejects with it when `timeout` is `NaN`,
   *   `-Infinity`, holds years, months or weeks, or is above
   *   `Number.MAX_SAFE_INTEGER` milliseconds
   * @throws `InterruptError` rejects with it if the thread is interrupted while
   *   blocked
   * @throws `KafkaError` rejects with it if an unexpected error occurs while
   *   trying to close the client; this error should be treated as fatal and
   *   indicate the client is no longer usable
   *
   * @remarks A callback Promise that never settles holds the close past its
   * timeout. Called from a `KafkaProducer`'s own callback, until the callback
   * has reported, after its `await`s too, it resolves at once and closes as
   * `close({ timeout: 0 })` a moment later, a positive timeout's warning
   * going to `process.emitWarning`; a negative timeout still rejects.
   */
  close(options: CloseArgs): Promise<void>;
  /**
   * Close this producer, waiting up to `timeout` for the pending requests:
   * the timeout on its own, the same as `close({timeout})`, Java's
   * close(Duration).
   *
   * @param timeout - The maximum time to wait for the producer to complete
   *   any pending requests. A timeout of zero means do not wait.
   * @returns resolving once the producer is closed
   */
  close(timeout: Duration): Promise<void>;

  /**
   * Closes the producer as `close()` does, so that `await using` closes it.
   *
   * @returns resolving once the producer is closed, rejecting as `close()`
   *   rejects
   *
   * @remarks *(js-only)* JavaScript's async disposal protocol, the form
   * Java's `Closeable.close()` takes in a `try`-with-resources block.
   */
  [Symbol.asyncDispose](): Promise<void>;
}
