# Changelog

All notable changes to the Node.js client (`@confluentinc/kafka-javascript`)
are documented in this file.

Before GA the public API is not stable, and an interface may change even in a
minor release.

## [4.4.0-beta.1] - Unreleased

Not published yet. It takes the npm name of the librdkafka-based client,
`@confluentinc/kafka-javascript`, and is told apart from it by version, as the
Rust-based Python client reuses PyPI's `confluent-kafka` at `4.4.0b1` (the
existing package's releases are 0.x and 1.x). Publishing under the shared name
needs the agreement of the team that owns it.

### Changes from the development builds

The call shape of the earlier development builds changed; the README's
"Migrating from the earlier development builds" lists every change. In short:
one object of Java-named parameters for every overload set (or the value on
its own for a one-parameter one), `send({ record, callback })`, a callback of
`({ metadata, exception })`, `close(timeout)` with a `Duration`, exactly
Java's `ProducerRecord` constructors, `undefined` refused (`close(undefined)`
included), a bare value of no overload's type refused with
`IllegalArgumentError`, `Header` / `RecordHeader` / `Headers` (`header.key()`,
`header.value()`, `[key, value]` pairs where headers are taken), `readonly` data fields, each
package imported from its own path (the root's namespaces are gone), `ExecutionError` from a failed
`get()`, errors without `code` / `errorName` / `retriable` / `apiError`,
Java's `long` as a `bigint` (`metadata.offset`, `metadata.timestamp`,
`record.timestamp`), keys and values borrowed until `send()` settles, a client keeping Node running until it is closed or collected, a client nobody closes destroyed once
collected (without blocking, and never while a call or a pending future of it waits), and Node.js 22.14 or
newer.

### Packaging

- The licence changed: 4.x is licensed under Apache-2.0, where the 1.x
  releases are MIT, which they stay on the `2.x` branch. The client is a
  translation of Apache Kafka's Java client, so every package ships Apache
  Kafka's NOTICE line.
- Released as three npm packages: `@confluentinc/kafka-javascript`, the
  compiled library, and a platform package per platform of the preview,
  `@confluentinc/kafka-javascript-linux-x64-gnu` (glibc) and
  `-darwin-arm64`, each carrying the addon with the Rust client linked
  statically, which npm installs from the main package's optional
  dependencies, pinned at its exact version, with no download fallback. No
  package builds or runs a script at install. Linux arm64 has no platform
  package in the preview: build from source there.
- Every package ships a `NOTICE` with Apache Kafka's credit line, and each
  platform package `THIRD_PARTY_LICENSES.txt`, the licences of the Rust
  crates linked into its addon.
- Pre-releases are published under the `beta` dist-tag
  (`npm install @confluentinc/kafka-javascript@beta`); `latest`, `rc` and
  `alpha` stay with the earlier client; the publish job refuses to put a
  pre-release on `latest`. Semaphore publishes, with a granular npm token and
  no provenance. The preview's versions are `-beta.N`, as the Python
  client's are `bN`, and the docs and the warning still call the stage the
  preview.
- Node.js 22.14 or newer (`engines`), tested on 22, 24 and 26.
- `MIGRATION.md`, shipped in the package, is the migration guide to 4.x for
  users of 1.x (both of its APIs) and of KafkaJS: what replaces what, what is
  not offered, what is not available yet and what changes silently, first of
  all `await send()` (accepted, not delivered) and the default partitioner
  (CRC-32; `partitioner.type: 'Murmur2RandomPartitioner'` keeps KafkaJS's
  murmur2 partitions).
- The published package has the folders behind its import paths
  (`producer/`, `common/config/`, ...), each with a `package.json` pointing
  into `dist/`, for TypeScript setups that do not read `exports`; a deep
  import fails with `ERR_PACKAGE_PATH_NOT_EXPORTED`.
- The interface is checked against a committed API report of the compiled
  declarations and the `exports` map (`api/`): before GA a change warns.
- While the client is in preview, the first client a process builds emits one
  `ExperimentalWarning`, which `--no-warnings` silences. The binding's debug
  lines are shown with `NODE_DEBUG=confluent_kafka`.
- The addon is loaded from the platform package, or else from the development
  build, `native/build/Release/`; when neither loads, the error names the platform,
  the supported ones and how to install or build for it.

### Producer

- `KafkaProducer`, `ProducerRecord`, `RecordMetadata`, Java's `Callback` and,
  from `common`, `KafkaFuture` and `KafkaError`, over the Rust client's C FFI.
- `KafkaProducer.create()` *(js-only)*: the constructor's arguments, with
  serde config functions that may return a Promise, such as a Schema
  Registry serializer's, each awaited in turn, the key's first, before the
  producer is built; a function that throws or rejects fails it with
  `KafkaError` "Failed to construct kafka producer", its `cause` the failure.
  The constructor refuses such a function with a `ConfigError` pointing to
  `create()`, and a class in a serde config key with the hint "did you mean
  `() => new X()`?" naming it.
- `send()` answers a serializer's error as Java's `KafkaProducer#doSend`
  does: an `ApiError` runs the callback once, with Java's failure metadata
  (the record's topic, its partition or -1, the rest -1), and `send()`
  resolves to a done future failed with it; a `TypeError`, Java's
  `ClassCastException`, rejects as a `SerializationError` "Can't convert key
  of class <class> to class <serializer> specified in key.serializer", the
  `TypeError` its `cause`, the classes named as JavaScript names them; any
  other error rejects as it is.
- Inside a `KafkaProducer`'s send callback, until the callback has
  reported, after its `await`s too and in a callback that waited for its
  turn, `flush()` of the same producer rejects with Java's `KafkaError`
  "KafkaProducer.flush() invocation inside a callback is not permitted
  because it may lead to deadlock.", and `close()`, or `close({ timeout })`
  with a timeout that isn't negative, resolves at once and closes with a
  zero timeout, after Java's warning for any timeout but zero, through
  `process.emitWarning`, as
  Java's `close()` returns from a callback. The callback runs under an
  `AsyncLocalStorage` mark naming its producer.
- `MockProducer`, Java's mock, over the Rust client's own mock through the
  C FFI, implementing `Producer`: the constructors `()` and `{ autoComplete,
  partitioner, keySerializer, valueSerializer }`, `send`, `flush`, `close`,
  `partitionsFor`, `metrics`, `setMockMetrics({ name, metric })` (Java's
  mock's own map, which `metrics()` returns), `history()` (the app's own
  records), `clear()`, `completeNext()`, `errorNext(e)`, `closed()` and
  `flushed()`,
  and Java's public error fields as the setters `setSendException`,
  `setFlushException`, `setPartitionsForException` and `setCloseException`,
  whose calls throw the very error given. The serializers run on every send,
  each with its own fresh empty `Headers`; every record goes to partition 0,
  as with Java's empty-cluster mock; what a delivery callback throws comes
  out of the call that completed the record, as in Java, the record's future
  completing all the same (Java's stays incomplete), and `flush()`
  completing every waiting record before it rejects with the first throw
  (Java's stops at it). The mock's callbacks run one at a time, in
  completion order, as the producer's do: one that waits for its turn behind
  an earlier callback's Promise runs once that settled, after `completeNext()`
  or `errorNext()` returned, and what it throws is kept as a rejection is,
  and `clear()` leaves it to run. A callback's Promise that rejects is the
  callback's error too, never logged: `send()` with `autoComplete` waits for
  it and rejects with it, and `flush()` rejects with it; after
  `completeNext()` or `errorNext()` it is kept, oldest first, and the next
  `send()`, `flush()` or `close()` rejects with the oldest, once; `flush()`
  and `close()` wait for the callbacks waiting for their turn and every
  callback Promise already started, `flush()` completing the waiting records
  first even with a kept error. Only a record's own `send()` gets its
  callback's error, with `autoComplete` a `send()` made from a callback's
  synchronous part settling after its own callback, which runs in its turn
  once the outer one settled, so a callback that awaits it never settles. A
  `close()` inside a callback the core runs in its drain, before its first
  `await`, does not wait for the callbacks, as Python's async mock; after
  it, or from a callback that waited for its turn, `close()` waits for that
  callback, and a `flush()` from a callback does too, unless a flush error is
  set, which it rejects with at once, so a callback that awaits either
  otherwise never settles: the mock makes no check of `KafkaProducer`'s
  callback mark, as Java's mock doesn't. A serializer's error, an
  `ApiError` or a `TypeError` included, rejects the mock's `send()` as it is,
  as Java's mock serializes with no `try`. A mock keeps Node running until
  it is closed, or until it is garbage collected and destroyed, and a call
  made on a closed mock until that call settles, as on a producer. A mock
  nothing references is collected with its native mock, closed or not, sends
  still waiting included, and a refused record or an error given to the mock is released
  as soon as the core is done with it. `partitionsFor(null)` rejects with the
  C API's `TypeError`, where Java's mock answers `[]`. Its `Cluster`
  constructor and the telemetry calls are left out.
- Java's `Producer` interface, a TypeScript interface that `KafkaProducer`
  implements. `KafkaFuture` is an abstract class, as Java's is: constructing
  it throws `TypeError`, and a subclass may be built. `DisconnectError` and
  `CoordinatorNotAvailableError` have Java's `INSTANCE`. `SslConfigs`,
  `SaslConfigs` and `SecurityConfig` keep Java's public constructor.
- `ProducerRecord` and `RecordMetadata` are data objects: Java's getters are
  public `readonly` fields (`metadata.offset`, `metadata.hasOffset`), which a
  spread and `JSON.stringify` keep (`structuredClone` / `postMessage` keep
  every field but a record's `headers`, which becomes `{}`). A `ProducerRecord`
  is frozen, so `send()` sends the fields its constructor checked. `SecurityProtocol` and
  `SslClientAuth` have Java's `Enum` methods, `name()`, `ordinal()`,
  `values()` and `valueOf()`; `toJSON()` returns the name, and so does
  `toString()`, but `SslClientAuth`'s, which writes it in lower case, as
  Java's does. A method that
  only reads throws `TypeError` when it is given an argument.
  `RecordMetadata` and the enums have private constructors.
- `ProducerRecord`, `RecordHeader` and `Headers` have Java's `equals` and
  `hashCode`, with Java's hash codes. A `Uint8Array` key or value is Java's
  `byte[]`: a record equals another only when it holds the same `Uint8Array`,
  and the bytes add nothing to its hash code; a string key or value compares
  as a string. A header's value is compared by its bytes, as Java's
  `RecordHeader` does.
- `Header`, `RecordHeader` and `Headers`, in `common/header`, with Java's
  members: `Header` is Java's interface, with `key()` and `value()` (a
  `Buffer`), `RecordHeader` the class that builds one
  (`new RecordHeader({ key, value })`), with a `toJSON()`, and `Headers` has
  `add`, `remove`, `lastHeader`, `headers(key)`, `toArray`, iteration and
  Java's `toString()`. A record's `headers` is its own `Headers`, built from a
  `Headers` or an iterable of `Header` objects and `[key, value]` pairs, in any
  order, a pair becoming a new `RecordHeader`, and so is `new Headers(...)`.
  `send()` makes the record's headers read-only, as Java's does: a later
  `add` or `remove` throws `IllegalStateError` "RecordHeaders has been
  closed.".
- `Headers` and `RecordHeader` are plain classes holding their own data, as
  Java's and Python's are, where development builds wrapped the client core's
  `RecordHeaders` and `RecordHeader`: a `RecordHeader` keeps the key and the
  value it is given, with no copy, a `Headers` the very `Header` objects
  added, so a header read back is the object added, and the client copies the
  headers for the core only at `send()`. A header key holding a NUL makes
  `send()` reject with `TypeError`, where the header used to refuse it when
  made, and `key()` returns the key as given, a lone surrogate included,
  which is sent as `?`. On read-only headers `remove(null)` throws
  `IllegalStateError`, Java's read-only check coming first. An iterator over a
  `Headers` sees a change made during the iteration, as a JavaScript array's
  iterator does, where Java's throws `ConcurrentModificationException`.
- A header value is bytes (`Uint8Array` or `null`), as in Java and Python: a
  string header value throws `TypeError` (encode it first,
  `Buffer.from(value, 'utf8')`), where development builds took a string.
- The app's `Buffer` / `Uint8Array` key and value are not copied: the client
  reads them after `send()` returns, so don't write to them, transfer them or
  resize them until the Promise from `send()` settles (awaiting `send()` is
  enough), and a serializer must return a new Buffer for each record. The
  client holds a reference on each until then. A string key or value needs
  `new StringSerializer()`, which encodes it to UTF-8 as Java's
  `StringSerializer` does, a lone surrogate as `?` (Node writes U+FFFD);
  without a serializer it throws `TypeError` pointing to `StringSerializer`. Header keys and config
  keys and values are encoded the same way; topic names are not.
- `send({ record, callback })` (or `send(record)`) resolves at hand-over with a
  `KafkaFuture` whose `get()` settles at delivery; `flush()` and `close()` /
  `close(timeout)`, a timeout being milliseconds or a `Temporal.Duration`
  (`RangeError` for one with years, months or weeks; `CloseArgs` is the type
  of `close`'s options). A call after `close()` goes to the client, which
  answers as Java's does: `send()` rejects with `IllegalStateError`, and
  `flush()` and a second `close()` resolve. Each Java overload has its own
  TypeScript signature.
  `KafkaProducer` has `[Symbol.asyncDispose]`, so `await using` closes it.
- The callback is Java's `onCompletion(metadata, exception)` as one object,
  `({ metadata, exception }) => ...`. A callback that returns a Promise is
  awaited (its result is wrapped with `Promise.resolve`): the record's future
  completes, and a `flush()` or `close()` covering the record returns, once
  it settled; a rejection is logged as a throw is, and reaches no caller,
  except from the callback a serializer's `ApiError` runs inside `send()`,
  whose throw or rejection rejects `send()`, as Java's does.
  Callbacks run one at a time, in the order their records complete, as
  Java's do: a later record's callback starts only once an earlier callback's
  Promise has settled.
- Inside one of a `KafkaProducer`'s own callbacks, before or after its first
  `await`, and in a callback that waited for its turn, `flush()` rejects with
  Java's `KafkaError` "KafkaProducer.flush() invocation inside a callback is
  not permitted because it may lead to deadlock.", and `close()`, and
  `close({ timeout })` with a timeout that isn't negative, close as
  `close({ timeout: 0 })` and resolve at once, after Java's "Overriding close
  timeout" warning through `process.emitWarning` for no timeout or a positive
  one. The client marks each callback with `AsyncLocalStorage`: every
  `await` in it, and every timer and Promise it starts, carry the mark until
  the callback has returned or its Promise has settled. A `MockProducer`
  makes no such check, as Java's mock doesn't. With a callback on every
  record the mark costs 2.6% of send throughput on Node 22, 6.5% under
  `--experimental-async-context-frame` (Node 24's default) and 8.3% for an
  `async` callback, by median over 11 runs of 3 million records; without a
  callback it costs nothing.
- `KafkaFuture` has Java's members: `completedFuture`, `allOf`,
  `toCompletionStage()` (a `Promise`), `thenApply`, `whenComplete`, `cancel`,
  `get()` and `get(timeout)`, `getNow`, `isCancelled`,
  `isCompletedExceptionally` and `isDone`. A failed send's `future.get()` (and
  `getNow`) rejects with `ExecutionError`, Java's `ExecutionException`, whose
  `cause` is the delivery error, the one the callback receives: check
  `e.cause`. A timed-out `get(timeout)` rejects with the root `TimeoutError`,
  and a cancelled future's `get()` with the root `CancellationError`, Java's
  `CancellationException` (an `IllegalStateError`). A record's future is never
  cancelled (`cancel()` returns `false`); the futures `completedFuture`,
  `allOf`, `thenApply` and `whenComplete` make can be. A `null` function or
  action fails the returned future when it would be called, as Java's fails
  with `NullPointerException`: `get()` rejects with `ExecutionError` whose
  `cause` is `TypeError('function must not be null')` or
  `TypeError('action must not be null')`.
- A producer keeps Node running from its creation until `close()` closes it,
  idle or not, as KafkaJS and 1.x do from `connect()` to `disconnect()`, or
  until it is garbage collected and destroyed: a script that never calls
  `close()` doesn't exit on its own until then. Once closed, a producer no
  longer holds Node, and its native client is released when it is garbage
  collected; a call made on a closed producer keeps Node running until it
  settles, as Java's call returns.
- Serializers: `new KafkaProducer({ configs, keySerializer, valueSerializer })`
  takes a `Serializer` (`common/serialization`) for each, or `null`: an
  object `{ serialize({ topic, headers, data }), close?() }`, Java's two
  `serialize` methods as one. They run in `send()`, key then value, are
  called for a null key or value too, and may return a Promise, which
  `send()` awaits (sends not awaited one by one may then reach the producer
  out of call order); what they return is a `Uint8Array` or `null`, borrowed
  like the app's bytes until `send()` settles. The producer's type arguments are inferred from them,
  and a producer without them is a `KafkaProducer<Uint8Array, Uint8Array>`.
  `close()` closes both; a failure there is a process warning. A function
  given where a serializer goes throws `TypeError` "... did you forget
  `new`?". `ProducerRecord<K, V>` is generic: its key and value are
  what the serializers take, checked at `send()` when there is no serializer.
  An omitted or `null` key or value binds `never`, through a signature per
  null combination, so `send()` takes the `ProducerRecord<K, V>` of the
  producer's serializers.
- Java's built-in serializer and deserializer classes (`common/serialization`),
  built with `new`: `StringSerializer`, `ByteArraySerializer`,
  `ShortSerializer`, `IntegerSerializer`, `LongSerializer`, `FloatSerializer`,
  `DoubleSerializer`, `BooleanSerializer`, `UUIDSerializer` and
  `VoidSerializer`, and their deserializers, Java's byte for byte: a lone
  surrogate is written as `?`. The String and UUID serdes are UTF-8 only,
  with no `configure()`.
- `KafkaProducer.NETWORK_THREAD_PREFIX` and `PRODUCER_METRIC_GROUP_NAME`, and,
  in `common`, `TopicPartition` (a frozen data object with a `toJSON()`),
  `Node` (a frozen data object) and `PartitionInfo` (Java's methods, its
  public constructors taking any iterable of `Node` for Java's `Node[]`, and
  `replicas()`, `inSyncReplicas()` and `offlineReplicas()` returning a new
  array each call). The three have Java's `equals` and `hashCode`, and an
  `int` argument beyond Java's `int` is a `RangeError`.
- `KafkaProducer.partitionsFor(topic)`, Java's `partitionsFor`: a Promise
  through the C API's `_cb` form, resolving to an array of `PartitionInfo`
  (Java's `List`), and rejecting with the core's errors (a metadata timeout,
  "topic cannot be null" as a `TypeError`). The gRPC server serves its
  `PartitionsFor` RPC.
- `KafkaProducer.metrics()`, Java's `metrics()`, synchronous: a
  `MetricNameMap<Metric>` (`common`, *js-only*: a read-only map keyed as
  `MetricName.equals` compares, by group, name and tags, with a `toJSON()`
  of its entries by that key) of `KafkaMetric`
  (`common/metrics`): Java's unmodifiable live view, its keys and size read
  at each call and a kept metric's value at each `metricValue()`, after
  `close()` too. `MetricName` (`common`) has Java's methods, its `tags()` a
  new `Map` on each call, whose values may be `null`, as Java's, and Java's `equals`,
  `hashCode` and `toString` (`tags={a=null}`); `KafkaMetric` has Java's public
  constructor, its value provider, configuration and time Java types this
  client does not translate (`MetricValueProvider`, `MetricConfig` and
  `Measurable` are placeholder types) and Java's `config()` getter; the
  setter `config(MetricConfig)` is left out (Q30). A long value is a
  `bigint`. The gRPC
  server serves its `Metrics` RPC.
- `RecordMetadata` has Java's public constructor, `new RecordMetadata({
  topicPartition, baseOffset, batchIndex, timestamp, serializedKeySize,
  serializedValueSize })`, a `long` taking a bigint or a whole number; every
  `RecordMetadata` is frozen.
- `TopicPartitionMap` and `TopicPartitionSet` (`common`, *js-only*), Java's
  `Map<TopicPartition, V>` and the `Set<TopicPartition>` the client returns:
  each keys its entries by `'<topic>:<partition>'` and keeps the original
  `TopicPartition`s, which `keys()`, `entries()` and iteration return. Neither
  extends `Map` or `Set`; `get()` returns `null` for a missing key, `size`
  is a property, as on `Map`, and so is `MetricNameMap`'s, `toString()` is Java's text and `toJSON()` writes a map by
  the string key (a bigint as a decimal string) and a set as its array.
  Their constructors, `get`, `has`, `add` and `delete` take the value on its
  own or by name (`has({ key })`), as `MetricNameMap`'s do, and their types
  declare both.

- Transactions, with Java's five calls on `KafkaProducer` and `Producer`:
  `initTransactions()`, `beginTransaction()`,
  `sendOffsetsToTransaction({ offsets, groupMetadata })`,
  `commitTransaction()` and `abortTransaction()`, each returning a Promise,
  `beginTransaction()` included *(deviation, as in Python: Java's returns at
  once)*, and none taking a timeout, as in Java: `max.block.ms` bounds each
  call's work with the broker. Once a commit or abort has succeeded, it
  waits with no time limit for the callbacks of the records it covers, so a
  callback Promise that never settles keeps it pending *(deviation: Java's
  times out after `max.block.ms`. Why: the core waits for every earlier send
  callback's report with no time limit. Goes when: the core bounds that wait
  by `max.block.ms`)*.
  A send is part of the transaction once its `send()` Promise has resolved.
  `commitTransaction()` waits for its delivery, so there's no need to await
  `future.get()` first. A send whose Promise hasn't resolved yet may be left
  out. `offsets` is a `TopicPartitionMap` of `OffsetAndMetadata`, and
  `groupMetadata` a `ConsumerGroupMetadata`, any consumer's, a
  `MockConsumer`'s too, as in Java. A send outside a transaction rejects
  with Java's `IllegalStateError`, and, as in Java, its record is appended
  anyway and is committed with the first later transaction that writes to
  its partition; until then a commit that doesn't write there waits for it
  and rejects with `TimeoutError` after `max.block.ms`, an abort fails the
  record, and `close()` waits until it expires. A transaction call made while
  another is pending rejects with `ConcurrentModificationError`
  "Transactional methods of KafkaProducer are not safe for concurrent
  access.", the core's answer, where Java's second `initTransactions()`,
  `commitTransaction()` or `abortTransaction()` shares the pending result;
  a call made while a commit or abort waits for its callbacks is not
  refused.
  Inside one of a `KafkaProducer`'s send callbacks, before or after its
  first `await`, each of the five rejects at once with a `KafkaError` naming
  the call ("KafkaProducer.commitTransaction() invocation inside a callback
  is not permitted because it may lead to deadlock."), nothing sent, where
  four of Java's would wait on its I/O thread until `max.block.ms`: a commit or
  abort awaited there would end the transaction and never settle.
  `examples/transactional_producer.js` and `examples/exactly_once.js` show
  them, and the gRPC server serves the five RPCs, so the Rust harness runs
  every transaction case on the JavaScript arm.
- `MockProducer`'s transactions, Java's mock's over the core's: the five
  calls, `fenceProducer()`, `transactionInitialized()`,
  `transactionInFlight()`, `transactionCommitted()`, `transactionAborted()`,
  `sentOffsets()`, `commitCount()` (a `bigint`), `uncommittedRecords()` (the
  app's own records), `consumerGroupOffsetsHistory()` and
  `uncommittedOffsets()`, and Java's five error fields as setters
  (`setInitTransactionException` to `setAbortTransactionException`), each
  error thrown again as the same object. `commitTransaction()` and
  `abortTransaction()` flush first, as Java's do, and a callback that throws
  or rejects rejects them, the transaction committed or aborted all the same,
  where Java's mock stops at the throw; awaited from one of the mock's own
  callbacks, a commit or abort that doesn't fail first never settles, where
  Java's mock commits; a `null` group metadata rejects with
  `IllegalArgumentError`, where Java's mock throws `NullPointerException`;
  a transaction call made while another is pending rejects with
  `ConcurrentModificationError`, as the producer's does, where Java's mock
  answers each call from its state.

### Consumer

- `KafkaConsumer` (`@confluentinc/kafka-javascript/consumer`), Java's consumer
  of the KIP-848 group protocol, over the Rust client's C FFI, implementing
  Java's `Consumer`: `subscribe` (topics, or a `SubscriptionPattern`, with or
  without a `ConsumerRebalanceListener`), `assign`, `unsubscribe`, `poll`,
  `commitSync`, `commitAsync`, `seek`, `seekToBeginning`, `seekToEnd`,
  `position`, `committed`, `partitionsFor`, `listTopics`, `pause`, `resume`,
  `paused`, `offsetsForTimes`, `beginningOffsets`, `endOffsets`,
  `currentLag`, `groupMetadata`, `metrics`, `assignment`, `subscription`,
  `wakeup`, `close()`, `close(CloseOptions)` and `[Symbol.asyncDispose]`.
  The waiting calls return Promises; `assignment()`, `subscription()`,
  `paused()`, `groupMetadata()`, `metrics()` and `wakeup()` answer at once.
  The consumer takes one call at a time, the core's
  `ConcurrentModificationError` passed through, `wakeup()` and `metrics()`
  excepted. A consumer keeps Node running until `close()` closes it, or
  until it is garbage collected and destroyed. Every
  consumer sets `group.protocol: 'consumer'`: the classic protocol, Java's
  default, is refused with the core's `UnsupportedOperationError`.
- `ConsumerRecord` and `ConsumerRecords`, Java's, a `ConsumerRecord` a frozen
  data object with Java's constructors; `OffsetAndTimestamp`,
  `SubscriptionPattern`, `ConsumerGroupMetadata`, `CloseOptions` with its
  `GroupMembershipOperation`, `GroupProtocol`, `ConsumerConfig`'s constants
  and the `ConsumerConfigs` type, and the consumer's error classes
  (`CommitFailedError`, `NoOffsetForPartitionError`, `OffsetOutOfRangeError`,
  ...).
- Zero copy on consume: a key or value is a `Buffer` over the memory the
  client fetched, which keeps that fetch alive until it is collected; where
  external buffers are refused, as on Electron, the client copies each key
  and value. A record's `Headers` is its own, copied out of the fetch on its
  first read or change.
- The ten deserializer classes of Java (`StringDeserializer`,
  `ByteArrayDeserializer`, `ShortDeserializer`, `IntegerDeserializer`,
  `LongDeserializer`, `FloatDeserializer`, `DoubleDeserializer`,
  `BooleanDeserializer`, `UUIDDeserializer`, `VoidDeserializer`, in
  `common/serialization`), checked against Java's bytes and messages; a
  deserializer as a constructor argument or through `key.deserializer` /
  `value.deserializer`, run inside `poll()`, and possibly returning a
  Promise; `KafkaConsumer.create()` *(js-only)* for config functions that
  return a Promise.
- `ConsumerRebalanceListener` and `OffsetCommitCallback`, each method taking
  one object of Java's parameter names and possibly returning a Promise,
  which the waiting call that runs it awaits; a listener without
  `onPartitionsLost` gets Java's default. While one runs, the calls Java's
  KIP-1306 callback view has go through the core's handle. What a callback
  throws, or rejects with, comes back as the same value, where Java's
  consumer has it.
- `MockConsumer`, Java's mock, over the Rust client's own mock: its
  constructors and its methods the FFI has (`addRecord`, `rebalance`,
  `losePartitions`, `setMaxPollRecords`, `setPollException`,
  `setOffsetsException`, `updateBeginningOffsets`, `updateEndOffsets`,
  `updateDurationOffsets`, `updatePartitions`, `closed`,
  `scheduleNopPollTask`, `lastPollTimeout`).
- Deviations from Java's consumer, each recorded with its reason:
  - while `poll()` awaits a deserializer's Promise, or seeks back, other
    calls on the consumer go through, and `position()` answers past the
    batch, where Java's `poll()` holds the consumer (accepted on
    2026-11-27);
  - a failing deserializer ends the batch where Java's does, and the
    consumer seeks back, so the next poll fails on the record again, as in
    Python;
  - the keys a serde config function reads are listed by the core as
    unused, where Java marks them used;
  - inside a listener or commit callback, `poll()`, `subscribe()`,
    `assign()`, `unsubscribe()`, `close()` and `subscription()` reject or
    throw with `ConcurrentModificationError`, where Java's listener may call
    them, as in Python;
  - `commitAsync({ offsets, callback: null })` rejects with `TypeError`, where
    Java's commits without a callback;
  - a negative timeout rejects with "Timeout must not be negative", and a
    negative `CloseOptions` timeout is read as zero;
  - the closed getters' `IllegalStateError` carries the core's panic prefix;
  - a null argument the FFI refuses, and a negative timeout, are refused
    before the core's closed, busy and `group.id` checks, which Java runs
    first, and `groupMetadata()` and `committed(null)` check `group.id`
    first;
  - a timed-out `close()`'s cause has the core's message;
  - `enforceRebalance()` is not translated, as in Python, and Java's
    `Pattern` subscriptions are left out for `SubscriptionPattern`;
  - `MockConsumer` does as the core's mock does where it differs from
    Java's (the consumer package's documentation lists each place).
- Left out, because the FFI has no entry point for them:
  `clientInstanceId`, `registerMetricForSubscription`,
  `unregisterMetricFromSubscription`, and the mock's `schedulePollTask`,
  `setClientInstanceId`, `disableTelemetry`, `injectTimeoutException` and
  `addedMetrics`.
- `examples/consumer.js` subscribes, polls, prints and commits. The consumer's
  broker tests also run over SSL and SASL_SSL (`make test-integration-ssl`,
  `make test-integration-sasl`), and `make test-stress` reads a million
  records through `StringDeserializer`s.

### Admin client

- `Admin` (`@confluentinc/kafka-javascript/admin`), Java's admin client over
  the Rust client's C FFI: `Admin.create(configs)` returns a
  `KafkaAdminClient` with the 45 calls the FFI has, from `createTopics` to
  `unregisterController`, each returning its `*Result` at once, as Java's
  does, with a `KafkaFuture` per key; a failed key rejects `get()` with an
  `ExecutionError` whose `cause` is its error. `close()` (no time limit),
  `close(timeout)` and `[Symbol.asyncDispose]`; an admin client keeps Node
  running until it is closed, or until it is garbage collected and destroyed,
  as a producer does.
- Java's `*Options` classes, built with one object of their fields or through
  Java's setters, the `*Result` classes, and the value classes, with Java's
  `equals`, `hashCode` and `toString()`, and `toJSON()`. The seven `*Description`
  classes are data objects, read through frozen fields; every other class
  keeps Java's methods.
- New import paths for the classes the calls take and return: `admin`,
  `common/acl`, `common/quota`, `common/resource`, `common/security/token`
  and `common/security/token/delegation`, with additions to `common`
  (`Uuid`, `TopicCollection`, `TopicPartitionInfo`, `TopicPartitionReplica`,
  the group and election enums, ...), `common/config` (`ConfigResource`, and
  the generated `TopicConfig` and `LogLevelConfig`) and
  `common/security/auth` (`KafkaPrincipal`).
- Maps and sets keyed by value classes *(js-only)*, as `TopicPartitionMap`:
  `UuidMap`, `TopicPartitionReplicaMap`, `ConfigResourceMap`,
  `AclBindingMap`, `AclBindingFilterMap`, `ClientQuotaEntityMap` and
  `MemberToRemoveSet`, each with `size` a property, as on `Map`.
- `ListGroupsResult.errors()` yields an `Error[]` and
  `ElectLeadersResult.partitions()` a `TopicPartitionMap<Error | null>`, so
  `e.message` reads with no check, as in Java; they were typed `unknown`.
- The admin description classes' collections (`TopicDescription.partitions`
  and `authorizedOperations`, the group descriptions' `members` and
  `authorizedOperations`, `UserScramCredentialsDescription.credentialInfos`,
  `LogDirDescription.replicaInfos`, `TransactionDescription.topicPartitions`)
  are plain collections a caller may change; `NewTopic.replicasAssignments()`
  and `configs()`, the Results' map accessors and the descriptions'
  `toJSON()` build new collections on each call, and `ListGroupsResult`'s
  futures yield plain arrays.
- A null argument of an admin call now reaches the core: its `TypeError`
  names the C parameter (`new_topics must not be null` where it said
  `newTopics must not be null`). `NewTopic` takes a null replica list, the
  group description Results a null key or future, `TopicDescription` null
  partitions, and the descriptions a null authorized operation, as Java's
  constructors do. `LogDirDescription` takes null `replicaInfos` too, and its
  field then reads `null`, where Java's `replicaInfos()` throws
  `NullPointerException` (a deviation the admin package doc lists).
- `KafkaAdminClient.close()` rejects a negative timeout with
  `IllegalArgumentError("The timeout cannot be negative.")` and stays open,
  as Java's does; it used to close at once.
- `MockAdminClient`, Java's mock, over the Rust client's own mock: its
  constructors, its `Builder` and the mock methods the FFI has (`addTopic`,
  `markTopicForDeletion`, `controller`, `setFetchesRemainingUntilVisible`,
  `timeoutNextRequest`, `updateBeginningOffsets`, `updateEndOffsets`,
  `updateConsumerGroupOffsets`).
- Left out, because the FFI has no entry point for them: the Raft voter,
  metadata quorum, `unregisterBroker`, metrics, telemetry, share-group and
  streams-group calls, and some of `MockAdminClient`'s members (the admin
  package's documentation lists them). Java's deprecated `listConsumerGroups`
  and `listClientMetricsResources` are not translated.
- `examples/admin/`, one example per call, taking the same command line as
  the Rust client's examples (`examples/README.md`); the examples are
  type-checked (`make typecheck-examples`) and linted.
- The gRPC conformance server serves the `AdminService`, so the Rust
  multilanguage suite's admin cases run against this client.
- Admin: a NUL in a group id, transactional id, SCRAM user, protocol type or
  topic list is now refused with a TypeError naming the call's own parameter
  (for example `groupIds must be an iterable of strings without null bytes`),
  not 'a topic name'.
- The admin client's static finals can't be reassigned, as the producer's
  can't: its enums, nested ones included, and `AdminClientConfig`,
  `TopicConfig` and `LogLevelConfig` are frozen, and `MockAdminClient`'s
  `DEFAULT_CLUSTER_ID` and `DEFAULT_LOG_DIRS`, `Uuid`'s constants and the
  other admin static finals are not writable or configurable.
- A form error lists each form's names in Java's parameter order:
  `describeTopics`' last form reads `(topics, options)`, and
  `TokenInformation`'s constructor lists `tokenRequester` between `owner`
  and `renewers`.

### Errors and security

- The error classes of Java's client, generated from the Java sources as the
  Python client's are: Java's names (`Exception` read as `Error`) and
  `extends` chain, in the module of their Java package (`common/errors`, ...),
  the Java built-in errors (`IllegalStateError`, ...) at the root,
  `IllegalArgumentError` and `IndexOutOfBoundsError` extending JavaScript's
  `RangeError`. An error the client reports is an instance of the class of its
  Java exception, with `name` (the class name), `message` and `cause` and no
  other public field: classify with `instanceof` (or `name`), not `err.code`
  or `err.retriable` (a retriable error is an `instanceof RetriableError`).
- An error's constructors are Java's forms with a message and a cause, by name
  or, with one parameter, the value on its own: `new KafkaError('boom')`,
  `new KafkaError({ message, cause })`, `new KafkaError(cause)`.
- Java's constructors that take a payload, by Java's parameter names beside
  `message` and `cause` and always by name
  (`new TopicAuthorizationError({ unauthorizedTopics })`, with Java's
  message), and Java's payload getters as methods (`unauthorizedTopics()` a
  `Set`, `recordTooLargePartitions()` a `TopicPartitionMap<bigint>`,
  `partitions()` a `TopicPartitionSet`, `groupId()`, `throttleTimeMs()`,
  ...), each returning a new collection; `GroupAuthorizationError.forGroupId`
  and `QuotaViolationError`'s `toString()` are Java's. A
  `Map<TopicPartition, Long>` is taken as a `TopicPartitionMap` only. An
  error the core reports carries its payload, read through the C API's view
  of its class (an invalid topic's `InvalidTopicError` lists it); a field
  the C API cannot give keeps its default, a recorded deviation
  (`CorrelationIdMismatchError`'s ids `-1`). `QuotaViolationError`'s
  `metric()` is a `KafkaMetric` with the metric's name and the error's value,
  as the .NET client builds it (Python keeps the name and group only).
  `RecordDeserializationError` has Java's full payload (`origin()`,
  `topicPartition()`, `offset()`, `timestamp()`, `timestampType()`,
  `keyBuffer()`, `valueBuffer()`, `headers()`) and its nested
  `DeserializationExceptionOrigin`; `LogTruncationError` has Java's
  constructors and `divergentOffsets()`, a `TopicPartitionMap<OffsetAndMetadata>`.
- `TimestampType` (`common/record`), Java's enum, its `name` field read
  through `toString()` (`'CreateTime'`; `forName` takes a string, a `null`
  matching no constant as in Java), and `OffsetAndMetadata`
  (`consumer`), a frozen data object with Java's constructors, `equals`,
  `hashCode` and `toString`, `offset` a bigint and `leaderEpoch` a number
  or null.
- A `null` the client rejects as Java's `NullPointerException` throws
  `TypeError` "<param> must not be null" (`record`, `configs`, a
  `SecurityProtocol.forName` name); where Java throws its own message
  ("Topic cannot be null.", "Null header keys are not permitted", "Header
  cannot be null.") the client keeps it.
- `ProducerConfig`, `SslConfigs`, `SaslConfigs` and `SecurityConfig` constants,
  generated from the Java sources (a constant `Set` a read-only set, a
  constant `List` a frozen array); `SslClientAuth` and `SecurityProtocol`.
  None of Java's static finals can be reassigned: the enum and config
  classes are frozen, and every other static final is not writable or
  configurable, so an assignment throws `TypeError` in strict-mode code.
- A form error lists each form's names in Java's parameter order, a tie
  going to the earliest-declared form, as the Python client's does.
- The client has no `ConfigDef` table and checks no config value: every
  value is written as a string (`true` as `"true"`, numbers and bigints in
  decimal, arrays joined with `,`, anything else by `String()`), `null` and
  `undefined` leave the key unset, and the core checks the keys and values
  with Java's messages naming the key. Unknown keys, a `kafkaJS` block
  included, reach the core, which lists the ones it does not use.
  `key.serializer` and `value.serializer` take a synchronous function
  `({ configs, isKey }) => serializer`, which the producer calls once with the
  whole configuration, in place of Java's class and its `configure()`; these
  two keys don't reach the core, while the keys the function reads do, and
  the core lists the ones it doesn't use (a `schema.registry.url`). The
  function gets the configuration with the `client.id` the core generated,
  once the core has checked the configuration, as Java configures a
  serializer. A class name, a serializer object or a
  function that returns a Promise there throws `ConfigError`, and a
  constructor argument wins. The `ProducerConfigs` type lists Java's producer
  keys for autocompletion and takes any other string.
- A second argument to an error constructor throws an `IllegalArgumentError`
  pointing to `{ message, cause }`. An error the client has nowhere else to
  report goes to `process.emitWarning`.
- A topic, a header key, or a config key or value holding a NUL byte throws a
  `TypeError`: C would read the NUL as the end of the string. Keys, values and
  header values are bytes and may hold any.

### Fixed

- A call made on a closed producer settles even when nothing else keeps Node
  running, with Java's answer. An awaited `close()`, `close(timeout)`,
  `[Symbol.asyncDispose]()` (an `await using` disposal) or `flush()` on a
  closed producer used to never settle: the code after its `await` never ran,
  and Node exited with code 0.
- Two `close()` calls at once on an open producer both settle: one of them
  used to be lost the same way. Every call made on a producer now keeps Node
  running until its answer, as Java's call returns: a send's hand-over,
  `flush()`, `partitionsFor()`, `close()` and the waits of a record's future,
  whose answers may come after the close's, on a `MockProducer` as on a
  `KafkaProducer`.
- The addon builds on Linux. It uses `dladdr`, which glibc declares only
  under `_GNU_SOURCE`, and compiles with `-std=c11`, which defines no feature
  macro, so it used to fail to compile there; it now defines `_GNU_SOURCE`.
- A closed producer collected while a callback's Promise was still pending
  (a `close()` made from the callback closes at once) frees what the record held natively: its send context, its slot and
  its native future used to stay allocated for good.
- Two copies of the package that load the one addon file (two versions in
  `node_modules` sharing one platform package) keep their own classes: each
  copy's producers report that copy's errors and `RecordMetadata`. The copy
  loaded last used to build both copies' errors and metadata. Each copy now
  loads an addon instance of its own.
- Delivery callbacks run one at a time, in completion order, as Java's run
  one after another on its I/O thread. A callback that returned a Promise
  used to let the callbacks of later records start, and their futures
  complete, before it settled.

### Known limitations

- One copy of the package per application: a record or header made by one
  copy is refused by a producer of another, and errors are no `instanceof`
  the other copy's classes.
- The preview doesn't support clients in worker threads. Create clients in
  the main thread, and send plain data to and from workers (a record's
  `Headers` as pairs).
- A default import (`import kafka from '@confluentinc/kafka-javascript'`)
  works only under Node's own ES module loader: compiled to CommonJS by an
  interop helper (TypeScript's `esModuleInterop`, Babel, a bundler) it would
  read a `default` the package does not have, so TypeScript rejects it (TS1192).
  Use `require`, named imports or `import * as`.
- Of the SASL mechanisms, only `PLAIN` is supported. Keys and certificates must
  be PEM (no JKS or PKCS12).
- An admin future's outcome reaches JavaScript on a later turn of the event
  loop, so right after a call `isDone()` is `false`, even on
  `MockAdminClient`, whose Java counterpart completes its futures before
  returning; `await future.get()` is unaffected.
- A call `MockAdminClient` does not implement fails its futures with
  `UnsupportedOperationError`, where Java's mock throws from the call; a
  `null` that Java stores and reads later is a `TypeError` at the admin call
  (the admin package's documentation lists both).

### Package

- Each Java package has its own import path (`<package>/producer`,
  `<package>/common/errors`, ...) with its own TypeScript declarations, and no
  index re-exports another; the root exports only the Java built-in errors and
  the `Duration` type.
- Written in TypeScript and published compiled (`dist/`: CommonJS, which
  `require` loads and an ES module `import`s, with its `.d.ts` declarations
  and source maps).
- Installing runs no build (`"gypfile": false`, no install scripts).
- Every package declares `"type": "commonjs"`, and publint checks each
  tarball.
- The tests run on Jest, and `tsc --strict` type-checks them, the
  verifiable clients' included (`make typecheck-tests`, through `checkJs`),
  against the compiled declarations, each deliberate misuse marked
  `@ts-expect-error`. A misuse `tsc` lets through carries none, such as
  `KafkaFuture.completedFuture({ value: undefined })`, whose value type is
  left unconstrained so that generic code can pass its value by name; the run
  time refuses it.
- The sources are formatted with Prettier, and
  `make docs` builds the HTML reference with TypeDoc. A docs lint
  (`eslint-plugin-jsdoc`) checks that each doc comment in `src/`, on a
  function, a method, an overload signature, an abstract method or an
  interface method, has a `@param` for each parameter (an options object as
  one), written `@param name - text`, and a `@returns` unless the
  declaration returns no value (`void`, `undefined` or `never`, alone or in a
  `Promise`) or is an interface's setter. A member with no doc comment is not checked.
