# Migrating to 4.x from 1.x and KafkaJS

`@confluentinc/kafka-javascript` 4.x is a new client under the same npm name:
a Node-API binding over the Confluent Kafka Rust client, whose contract is the
Java client's. It replaces both APIs of 1.x, the KafkaJS-style one
(`require('@confluentinc/kafka-javascript').KafkaJS`) and the node-rdkafka-style
one (`Producer`, `produce()`, events), and it is the client to move to from
KafkaJS. 4.x has one API, shaped like Java's: code written for either API of
1.x, or for KafkaJS, has to change.

This guide lists what users of 1.x and KafkaJS lose and what replaces it: the
call sites to rewrite, what is not offered, what is not available yet, and the
code that keeps running with another meaning. It is not exhaustive. The
preview, `4.4.0-beta.1`, has the **producer, with its transactions, the
consumer and the admin client**.

Two rules explain most rows at once:

- **Java's names and Java's shapes.** Classes, methods and parameters are
  Java's (`KafkaProducer`, `ProducerRecord`, `send`, `flush`, `close`;
  `KafkaConsumer`, `subscribe`, `poll`, `commitSync`), and a call takes Java's
  parameters by name in one object, or, for a form with one parameter, the
  value on its own: `send({ record, callback })`, `send(record)`,
  `close(5000)`, `close({ timeout: 5000 })`, `poll(1000)`,
  `subscribe({ topics, callback })`. Any other set of names throws (or
  rejects with) `IllegalArgumentError`, listing Java's forms.
- **Java's configuration keys.** The configuration is a plain object of Java's
  dotted keys (`bootstrap.servers`, `linger.ms`, `max.request.size`), not
  librdkafka's names and not a `kafkaJS` block.

## Install

```bash
npm install @confluentinc/kafka-javascript@beta
```

The 4.x pre-releases, the preview, are published under npm's `beta` dist-tag only; `latest`
stays on the 1.x line until 4.x is generally available, so a plain
`npm install @confluentinc/kafka-javascript`, and a `^1` range, keep installing
1.x. The npm 1.x releases are built from the `2.x` branch of
[confluent-kafka-javascript](https://github.com/confluentinc/confluent-kafka-javascript),
and their fixes go out under the `legacy` dist-tag.

4.x runs on **Node.js 22.14 or newer**, the long-term-support releases that
have not reached end of life (tested on 22, 24 and 26); the release notes say
when a Node.js release is dropped. 1.x ran on older releases: upgrade Node.js
first. The preview has prebuilt packages for Linux x64 with glibc 2.28 or newer
and for macOS 11 or newer on Apple silicon; elsewhere, build it from source
(`README.md`). Nothing builds or downloads at install.

## Read this first: two changes that keep code running

Both change the result of code that compiles and runs unchanged; check every
producer for them.

1. **`await send()` means accepted, not delivered.** In 1.x's KafkaJS-style
   API and in KafkaJS, `await producer.send({ topic, messages })` waits until
   the broker acknowledges the records and returns their metadata. Here
   `send()` resolves once the producer has **accepted** the record, with a
   `KafkaFuture`, and `await future.get()` waits for **delivery**:

   <!-- snippet: fragment -->
   ```js
   const future = await producer.send(record);   // accepted
   const metadata = await future.get();          // delivered, or rejects
   ```

   Code that ignores the result of `await send()` (an app that commits its
   consumer offsets once `send()` resolved, or logs "sent") no longer knows
   that the record was delivered: a send that fails later fails silently for
   it. TypeScript flags code that reads the result, now a `KafkaFuture`, but
   not code that ignores it. Await `future.get()`, pass a `callback`, or
   `await producer.flush()` before relying on delivery.

2. **The default partitioner hashes keys with CRC-32.** A record with a key
   goes to `CRC-32(key) mod partitions`, as librdkafka's `consistent_random`,
   1.x's node-rdkafka-style default, does. 1.x's KafkaJS-style API and KafkaJS
   (like the Java client) hash with **murmur2**, so the same key lands on
   another partition: ordering by key, and anything that assumes which
   partition holds a key, breaks without an error. To keep the partitions of
   a KafkaJS-style producer, or of a Java one, set:

   <!-- snippet: fragment -->
   ```js
   new KafkaProducer({ 'bootstrap.servers': 'broker:9092', 'partitioner.type': 'Murmur2RandomPartitioner' });
   ```

   `partitioner.type` takes `ConsistentRandomPartitioner` (the default),
   `Murmur2RandomPartitioner` or `RoundRobinPartitioner`. The default is the
   Rust core's, and the client keeps it: keys can land on other partitions
   than with 1.x's KafkaJS-style API, KafkaJS or Java. A record without a key
   goes to a sticky partition chosen by load (Java's KIP-794 behaviour), not
   to a random one per record.

## 1. Rewriting call sites

### Construction and lifecycle

| 1.x / KafkaJS | 4.x | Note |
|---|---|---|
| `new Kafka({ kafkaJS: { brokers } }).producer({ kafkaJS: { ... } })` | `new KafkaProducer({ 'bootstrap.servers': 'host:9092', ... })`, or `new KafkaProducer({ configs })` | Imported from its package path: `require('@confluentinc/kafka-javascript/producer')`. A `kafkaJS` block is ignored: it reaches the core as an unknown key, which the core lists in one log line as unused and otherwise ignores |
| `new Kafka.Producer(conf)` (node-rdkafka style) | `new KafkaProducer(configs)` | Java's keys (Configuration, below) |
| `await producer.connect()` | nothing: a client is ready once it is constructed, as in Java | There is no `connect()`; calling it is a `TypeError` |
| `await producer.disconnect()` | `await producer.close()`, or `await using producer = new KafkaProducer(...)` | `close()` waits without a time limit for the records already sent (Java's `close()`); `close(0)` or `close({ timeout: 0 })` does not wait for them. As 1.x and KafkaJS from `connect()` to `disconnect()`, a producer keeps Node running from its creation until `close()` closes it, or until it's garbage collected and destroyed: a script that never closes it doesn't exit on its own until then |
| `producer.disconnect(timeout, cb)` | `await producer.close(timeout)` | A timeout is a number of milliseconds or a `Temporal.Duration`; `0` means "don't wait", `Infinity` no limit; a negative one throws `IllegalArgumentError` |
| events: `producer.on('ready' / 'event.error' / 'delivery-report' / 'disconnected', ...)` | none | There is no event emitter. An operation's error rejects its Promise or fails its future; a record's delivery goes to its `callback` and its future |
| `logger`, `logLevel`, `log_level`, `debug` options, `event.log` | none | No config value is a callback or a logger. The Rust core logs to stderr under `RUST_LOG`; the binding's own debug lines show with `NODE_DEBUG=confluent_kafka`; its warnings use `process.emitWarning` |

### Producing

| 1.x / KafkaJS | 4.x | Note |
|---|---|---|
| `producer.send({ topic, messages: [{ key, value, partition, headers, timestamp }] })` | one `send()` per record: `send(new ProducerRecord({ topic, partition, timestamp, key, value, headers }))` | A record is a class instance built with Java's constructors; a plain `{ topic, messages }` object is refused with `IllegalArgumentError` (send's forms are `(record)` and `(record, callback)`) |
| `producer.sendBatch({ topicMessages })` | `send()` in a loop | The core batches records itself |
| `producer.produce(topic, partition, value, key, timestamp, opaque, headers)` (node-rdkafka style) | `send({ record: new ProducerRecord({ ... }), callback })` | The `opaque` is a closure over whatever the callback needs |
| a record field left out or `undefined`: `{ topic, value, headers }` | the fields of one of Java's six `ProducerRecord` constructors, e.g. `{ topic, partition: null, key, value, headers }` | A record with headers or a timestamp names its `partition`; `null` lets the producer choose. `{ topic, partition, value }` is no Java constructor. `undefined` is never a value: leave the key out, or pass `null` (Java's null; a `null` value is a tombstone) |
| `partition: -1` ("any"), `timestamp: 0` or `Date.now()` strings | `partition: null`, `timestamp: null` (the producer's clock) | A negative partition or timestamp throws `IllegalArgumentError`, with Java's message; `timestamp: 0` is the literal epoch |
| headers as an object `{ k: 'v' }` or `[key, value]` pairs, string values | `[key, value]` pairs, `[['k', Buffer.from('v')]]`, or `RecordHeader` objects, `new RecordHeader({ key: 'k', value: Buffer.from('v') })` (`common/header`), mixed in any order, or a `Headers` | Header values are bytes or `null`: encode a string first. Header keys are strings; an object `{ k: 'v' }` throws `TypeError` |
| the delivery report `(err, report)`, run by `poll()` / `setPollInterval()` | the callback `({ metadata, exception }) => ...`, one object with Java's parameter names | It runs on the JavaScript thread, before the record's future completes, without any polling: delete `producer.poll()` and `setPollInterval()`. On failure `metadata` has Java's `-1` fields. It may return a Promise, which the producer awaits |
| `dr_cb: true`, `dr_msg_cb` | the `callback` of each `send()` | Per send, not per client |
| `acks`, `timeout`, `compression` per `send()` (KafkaJS) | the producer's `acks`, `delivery.timeout.ms` and `compression.type` configuration | Java sets them per producer |
| `stats_cb` with `statistics.interval.ms` (librdkafka's JSON statistics, pushed on a timer) | `producer.metrics()`, read when you call it | Java's metrics: a `MetricNameMap<Metric>` keyed by `MetricName` (group, name and tags), a live view, each kept `metric.metricValue()` measured when called; `metrics().get(new MetricName({ name: 'record-send-total', group: 'producer-metrics', description: '', tags: new Map([['client-id', id]]) }))`. `statistics.interval.ms` reaches the core as an unknown key |
| `producer.getMetadata({ topic }, cb)` (node-rdkafka style), the KafkaJS admin's `fetchTopicMetadata` for a producer's topic | `await producer.partitionsFor(topic)` | Java's `partitionsFor`: a Promise of `PartitionInfo[]`, each with `topic()`, `partition()`, `leader()`, `replicas()`, `inSyncReplicas()` and `offlineReplicas()` (`Node`s), waiting up to `max.block.ms` for the topic's metadata |
| a string key or value given as it is | `keySerializer: new StringSerializer()` / `valueSerializer: new StringSerializer()`, or `{ 'key.serializer': () => new StringSerializer() }` | `StringSerializer` (`common/serialization`) writes a string as Java's does, in UTF-8; without a serializer a key or value is bytes, and a string throws `TypeError` pointing to it (Section 5). A serializer is `{ serialize({ topic, headers, data }) }`, and may return a Promise |
| a hand-written mock of the producer, `jest.mock(...)` | `new MockProducer()`, Java's mock (`producer`) | It implements `Producer` and is the core's own mock: `history()` returns the records sent, `completeNext()` / `errorNext(e)` complete them, `setSendException(e)` (and the flush, close and `partitionsFor` setters) makes a call throw `e`. Close every mock: it keeps Node running until closed, or until it's garbage collected and destroyed |
| `await producer.flush({ timeout })` / `flush(timeout, cb)` | `await producer.flush()` | Java's `flush()` takes no timeout: it waits until every record sent before it is delivered or failed |

### Transactions

The five calls are Java's, on the producer, and each returns a Promise,
`beginTransaction()` included: `initTransactions()` once, then for each
transaction `beginTransaction()`, the sends, `sendOffsetsToTransaction()`
for a consume-transform-produce loop, and `commitTransaction()` or
`abortTransaction()`. No call takes a timeout: as in Java, `max.block.ms`
(60 seconds by default) bounds each call's work with the broker, after which
it rejects with Kafka's `TimeoutError` (`common/errors`). A commit or abort
that has succeeded then waits, with no time limit, for the callbacks of the
records it covers *(deviation: Java's commit times out after `max.block.ms`
while a callback holds its I/O thread. Why: the core waits for every earlier
send callback's report with no time limit. Goes when: the core bounds that
wait by `max.block.ms`)*. The group of
`sendOffsetsToTransaction()` is named by the consumer's whole group metadata,
`consumer.groupMetadata()`, never by a group id or the consumer object.
`README.md` ("Transactions") has the rest.

| 1.x / KafkaJS | 4.x | Note |
|---|---|---|
| `transactionalId`, `transactionTimeout` (1.x's KafkaJS-style API, KafkaJS); `transactional.id`, `transaction.timeout.ms` (callback API) | `transactional.id`, `transaction.timeout.ms` | Java's keys; `transactional.id` turns on idempotence, which is on by default anyway |
| `producer.initTransactions(timeout, cb)`, `initTransactions(cb)` (callback API: 5 seconds by default) | `await producer.initTransactions()` | No timeout argument: `max.block.ms` bounds it. After a timed-out `initTransactions()` only that call may be retried |
| `await producer.connect()`, which also initialized the transactions, within 5 seconds (1.x's KafkaJS-style API) | `await producer.initTransactions()`, once, after the constructor | There is no `connect()` |
| `producer.beginTransaction(cb)` (callback API); `await producer.transaction()` (1.x's KafkaJS-style API, resolving to the producer itself); `const transaction = await producer.transaction()` (KafkaJS, which also initialized the producer id on its first call) | `await producer.beginTransaction()` | It returns a Promise: await it before sending, or a send can reach the producer before the transaction has begun. There is no transaction object |
| `transaction.send()`, `transaction.sendBatch()` (KafkaJS: only the transaction object's sends are in it) | `producer.send(record)` between `beginTransaction()` and the commit | Every send of a transactional producer belongs to the transaction open when the producer takes it. A send is part of the transaction once its `send()` Promise has resolved. `commitTransaction()` waits for its delivery, so there's no need to await `future.get()` first. A send whose Promise hasn't resolved yet may be left out: await the sends, with `Promise.all` for several, before the commit. A send outside a transaction rejects, but its record is appended anyway and is committed with the first later transaction that writes to its partition (Section 5) |
| `commitTransaction(timeout, cb)`, `abortTransaction(timeout, cb)` (callback API: 5 seconds by default); `commit()`, `abort()` (1.x's KafkaJS-style API, 5 seconds; KafkaJS, on the transaction object) | `await producer.commitTransaction()`, `await producer.abortTransaction()` | No timeout argument: `max.block.ms` bounds each call's work with the broker, but a commit or abort that has succeeded then waits, with no time limit, for its records' callbacks. After a timed-out commit or abort only that call may be retried: another call rejects with `IllegalStateError` |
| `sendOffsetsToTransaction(offsets, consumer, timeout, cb)`: an array of `{ topic, partition, offset }` and the consumer itself (callback API) | `await producer.sendOffsetsToTransaction({ offsets, groupMetadata: consumer.groupMetadata() })` | `offsets` is a `TopicPartitionMap` of `OffsetAndMetadata`, the next offset to read for each partition (`records.nextOffsets()`); the group is named by its `ConsumerGroupMetadata` (group id, generation, member id and instance id), from the consumer that read the records. No timeout argument |
| `sendOffsets({ consumer, topics: [{ topic, partitions: [{ partition, offset }] }] })` (1.x's KafkaJS-style API, which refused a `consumerGroupId`) | `sendOffsetsToTransaction({ offsets, groupMetadata: consumer.groupMetadata() })` | As above |
| `transaction.sendOffsets({ consumerGroupId, topics })` (KafkaJS) | `sendOffsetsToTransaction({ offsets, groupMetadata: consumer.groupMetadata() })` | A group id alone is not taken: Java takes the consumer's whole group metadata, so that offsets from a consumer that a rebalance has moved on fail the transaction instead of being committed |
| `transaction.isActive()`, `producer.isActive()` | none | Java has no such call: the app knows whether it began a transaction |
| error flags: `error.abortable`, `error.fatal`, `error.retriable` (1.x's KafkaJS-style API), `isTxnRequiresAbort`, `isFatal`, `isRetriable` (callback API) | error classes, as in Java's example: close the producer on `ProducerFencedError`, `OutOfOrderSequenceError` or `AuthorizationError`, abort the transaction on any other `KafkaError` | `examples/transactional_producer.js` |
| a hand-written transactional mock | `MockProducer`'s transactions: `transactionCommitted()`, `commitCount()`, `uncommittedRecords()`, `consumerGroupOffsetsHistory()`, `fenceProducer()`, and a setter per call for the error it throws | Java's mock, over the core's (`README.md`, "MockProducer") |

### Consuming

| 1.x / KafkaJS | 4.x | Note |
|---|---|---|
| `new Kafka({ kafkaJS: { brokers } }).consumer({ kafkaJS: { groupId } })`, `new Kafka.KafkaConsumer(conf, topicConf)` | `new KafkaConsumer({ 'bootstrap.servers': 'host:9092', 'group.id': 'g', 'group.protocol': 'consumer' })`, or `new KafkaConsumer({ configs, keyDeserializer, valueDeserializer })` | Imported from `require('@confluentinc/kafka-javascript/consumer')`. Every consumer sets `group.protocol: 'consumer'` (KIP-848), the only group protocol the client has; without it the constructor throws `UnsupportedOperationError`. As the producer, it is ready once constructed: there is no `connect()`, and `close()` replaces `disconnect()` |
| `await consumer.subscribe({ topics, fromBeginning: true })`, `subscribe({ topic })` | `await consumer.subscribe(topics)` (any iterable of names), with `'auto.offset.reset': 'earliest'` in the configuration for `fromBeginning` | A bare string, alone or as `{ topics: 't' }`, rejects with `TypeError`: pass an array. A topic `RegExp` becomes a `SubscriptionPattern` (below) |
| `await consumer.run({ eachMessage: async ({ topic, partition, message }) => ... })`, `eachBatch` | a `poll()` loop: `for (;;) for (const record of await consumer.poll(1000)) ...` | Java's shape: one call reads one batch, in the app's own loop, so there is no `partitionsConsumedConcurrently`. `poll(timeout)` waits up to `timeout` milliseconds (a `Temporal.Duration` too); `0` means "don't wait" |
| 1.x's `consumer.consume()` with `consumer.on('data', ...)`, `consume(n, cb)`, `setDefaultConsumeTimeout()` | `await consumer.poll(timeout)`, which resolves to a `ConsumerRecords` | There is no event emitter and no flowing mode: the loop calls `poll()` |
| `message.value`, `message.key` (Buffers), `message.offset` (a string), `message.headers` (an object) | `record.value`, `record.key` (Buffers, or what the deserializers return), `record.offset` (a `bigint`), `record.headers` (a `Headers`: `lastHeader(key)?.value()`, iteration) | A `ConsumerRecord` is a frozen data object, read through fields. A key or value points into the memory the client fetched, so a value kept for long holds that whole fetch: copy it with `Buffer.from(value)` |
| a string value read with `message.value.toString()` | `valueDeserializer: new StringDeserializer()` (`common/serialization`), or `{ 'value.deserializer': () => new StringDeserializer() }` | The serdes go in the constructor, or in Java's serde keys as a function; a deserializer is `{ deserialize({ topic, headers, data }) }` and may return a Promise |
| `consumer.commitOffsets([{ topic, partition, offset }])`, 1.x's `commit()`, `commitMessage(msg)` | `await consumer.commitSync()` (the offsets after what `poll()` returned), `await consumer.commitSync(offsets)` or `await consumer.commitAsync({ offsets, callback })` | Java's names, and both return Promises: only `commitSync()` waits for the broker; `commitAsync()` settles once the core has taken the commit, and its `callback({ offsets, exception })` gets the broker's answer, inside the next waiting call. `offsets` is a `TopicPartitionMap` of `OffsetAndMetadata`: the next offset to read, `record.offset + 1n` |
| `consumer.seek({ topic, partition, offset })` | `await consumer.seek({ partition: new TopicPartition({ topic, partition }), offset })` | A partition is a `TopicPartition` (`common`), the offset a `bigint` or a whole number |
| `consumer.pause([{ topic, partitions }])`, `resume(...)` | `await consumer.pause(partitions)`, `await consumer.resume(partitions)`, an iterable of `TopicPartition`s | `consumer.paused()` and `consumer.assignment()` return a `TopicPartitionSet` |
| `subscribe({ topics: [/^orders-/] })`, a topic regular expression | `subscribe(new SubscriptionPattern('orders-.*'))` | The broker matches the whole topic name with RE2/J (KIP-848), so a pattern is a string in a `SubscriptionPattern`; a `RegExp` throws `TypeError` pointing to it |
| `rebalance_cb`, KafkaJS's `GROUP_JOIN` event, `consumer.on('rebalance', ...)` | a `ConsumerRebalanceListener` given to `subscribe({ topics, callback })`: `{ onPartitionsRevoked({ partitions }), onPartitionsAssigned({ partitions }), onPartitionsLost?({ partitions }) }` | Each method takes one object, as Java's take its parameter, and runs inside the waiting call that delivers it (`poll()`, `unsubscribe()`, `close()`). A listener must finish, and must await what it starts: the call, and the rebalance, wait until it, and the Promise it returns, settle, and one that never settles holds them without a time limit. Inside it, `commitSync()`, the seeks, `pause()`, `position()` and the other calls a listener needs work; `poll()`, `subscribe()`, `assign()`, `unsubscribe()` and `close()` reject with `ConcurrentModificationError` |
| `offset_commit_cb` | the `callback` of `commitAsync()` | Per commit, not per client |
| `await consumer.disconnect()` while `run()` is going | `consumer.wakeup()`, let the loop end on its `WakeupError`, then `await consumer.close()` | `close()` during a pending `poll()` fails, as in Java: stop the poll loop first. A consumer keeps Node running until `close()` closes it, or until it's garbage collected and destroyed |
| a hand-written mock of the consumer | `new MockConsumer('earliest')`, Java's mock (`consumer`) | It implements `Consumer` and is the core's own mock: `addRecord()`, `rebalance()`, `updateBeginningOffsets()`, ... Close every mock |

### Reading results and values

| 1.x / KafkaJS | 4.x | Note |
|---|---|---|
| `RecordMetadata[]` from `send()`: `{ topicName, partition, baseOffset, errorCode }` | `RecordMetadata` from `future.get()`: `metadata.topic`, `.partition`, `.offset`, `.hasOffset`, `.timestamp`, `.serializedKeySize`, ... | A **data object**: Java's getters are `readonly` fields, so they read without `()`. **Silent:** `offset` and `timestamp`, Java's `long`, are bigints (`metadata.offset === 0n`), where 1.x's callback API gives numbers and its KafkaJS-style API strings; `JSON.stringify` writes them as decimal strings |
| other reads | methods, with `()`: `header.key()`, `header.value()`, `future.isDone()`, `SecurityProtocol.SSL.name()`, `records.count()` | Only the data objects (`ProducerRecord`, `RecordMetadata`, `TopicPartition`, `Node`, `OffsetAndMetadata`, `ConsumerRecord`, the admin client's seven `*Description` classes) read through fields. Without the `()` a read returns the function itself and raises no error |
| `err.code`, `err.type`, `err.retriable`, `KafkaJSError` subclasses | Java's classes, `Exception` read as `Error`: `instanceof RetriableError`, `instanceof TopicAuthorizationError`, `err.name` as the fallback | An error has no `code` or `retriable` field; they read `undefined`. The classes follow Java's `extends` chain and are in their packages (`common/errors`, `producer`, ...) |
| an error's details as fields (KafkaJS's `KafkaJSProtocolError.type`, 1.x's `err.message` parsed for the topics) | Java's payload getters, methods with `()`: `err.unauthorizedTopics()` (a `Set`), `err.recordTooLargePartitions()` (a `TopicPartitionMap<bigint>`, or `null`), `err.invalidTopics()`, `err.groupId()`, `err.throttleTimeMs()` | Each returns a new collection the caller may change. An error is built with them by name: `new TopicAuthorizationError({ unauthorizedTopics: ['t'] })` |
| a map or set keyed by `'topic:partition'` strings, or by `{ topic, partition }` objects | `TopicPartitionMap` and `TopicPartitionSet` (`common`) | A `Map` compares object keys by identity, so a new `TopicPartition` would miss; these compare by topic and partition and keep the original `TopicPartition`s. Where Java takes a `Map<TopicPartition, V>` only a `TopicPartitionMap` is taken, and a `Map` throws `TypeError` with a hint |
| a failed `await send()` rejected with the delivery error | `send()` rejects with what Java's `send()` throws (a closed producer, a metadata timeout); `future.get()` rejects with an `ExecutionError` whose `cause` is the delivery error | Only `get()` wraps the failure, as Java's `Future.get()` does; the callback's `exception` and `toCompletionStage()` give the error itself |
| deep imports: `@confluentinc/kafka-javascript/types/kafkajs`, `.../lib/...` | each package from its own path: `@confluentinc/kafka-javascript/producer`, `/admin`, `/common`, `/common/errors`, `/common/header`, `/common/config`, `/common/acl`, ... | A deep import fails with Node's `ERR_PACKAGE_PATH_NOT_EXPORTED`. The package root exports only Java's built-in errors and the `Duration` type |

### Configuration

The configuration is a plain object of Java's keys (a `Map` throws
`TypeError`). librdkafka's names, and the `kafkaJS` block's options, are not
read: a librdkafka key the client does not know reaches the core as an unknown
key, which the core lists in one log line and otherwise ignores.

| librdkafka (1.x) | KafkaJS / 1.x KafkaJS-style | 4.x (Java) |
|---|---|---|
| `metadata.broker.list`, `bootstrap.servers` | `brokers: [...]` | `bootstrap.servers: 'a:9092,b:9092'` (or an array) |
| `client.id` | `clientId` | `client.id` |
| `queue.buffering.max.ms`, `linger.ms` | — | `linger.ms` |
| `batch.num.messages` | — | `batch.size` (bytes, not records) |
| `message.max.bytes` | — | `max.request.size` |
| `compression.codec` | `compression` per send | `compression.type` |
| `request.required.acks` | `acks` per send | `acks` (`'all'`, `0`, `1`) |
| `message.timeout.ms` | `timeout` per send | `delivery.timeout.ms` |
| `enable.idempotence` | `idempotent` | `enable.idempotence` (on by default, as in Java) |
| `max.in.flight` | `maxInFlightRequests` | `max.in.flight.requests.per.connection` |
| `socket.connection.setup.timeout.ms` | `connectionTimeout` | `socket.connection.setup.timeout.ms` |
| `request.timeout.ms` | `requestTimeout` | `request.timeout.ms` |
| `retries`, `retry.backoff.ms` | `retry: { retries, initialRetryTime }` | `retries`, `retry.backoff.ms`, `retry.backoff.max.ms` |
| `security.protocol` | `ssl: true`, `sasl: { ... }` | `security.protocol` (`SSL`, `SASL_SSL`, ...) |
| `ssl.ca.location` | `ssl: { ca }` | `ssl.truststore.location` (a PEM file) or `ssl.truststore.certificates` (PEM text) |
| `ssl.certificate.location`, `ssl.key.location` | `ssl: { cert, key }` | `ssl.keystore.location` (one PEM file with the chain and the key), or `ssl.keystore.certificate.chain` and `ssl.keystore.key` |
| `sasl.mechanisms`, `sasl.username`, `sasl.password` | `sasl: { mechanism, username, password }` | `sasl.mechanism` and `sasl.jaas.config` (`org.apache.kafka.common.security.plain.PlainLoginModule required username="..." password="...";`); the preview supports `PLAIN` only |
| `partitioner` | `createPartitioner` | `partitioner.type` (Read this first, above) |
| `transactional.id`, `transaction.timeout.ms` | `transactionalId`, `transactionTimeout` | `transactional.id`, `transaction.timeout.ms` |
| `group.id` | `groupId` | `group.id`, with `group.protocol: 'consumer'` |
| `auto.offset.reset` (`smallest`, `earliest`, ...) | `fromBeginning: true` | `auto.offset.reset: 'earliest'` (`'latest'`, the default, `'none'`, `'by_duration:<ISO-8601 duration>'`) |
| `enable.auto.commit` | `autoCommit` (a `run()` option) | `enable.auto.commit` (on by default, as in Java) and `auto.commit.interval.ms` |
| — | `eachBatch`'s batch size | `max.poll.records` |
| `isolation.level` | `readUncommitted` | `isolation.level` (`read_committed` by default, as in 1.x and KafkaJS, where Java's default is `read_uncommitted`) |

The config constants are Java's: `ProducerConfig.LINGER_MS_CONFIG`,
`SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG`, `SaslConfigs.SASL_JAAS_CONFIG`.
Every value is written as a string (`true` as `"true"`, numbers and bigints
in decimal, arrays joined with `,`, anything else by `String()`), and the
core checks it, throwing `ConfigError` with Java's message naming the key;
`null` and `undefined` leave a key unset.

**1.x's serializer builder keys.** `js.key.serializer.builder` and
`js.value.serializer.builder` (1.x's Schema Registry serde builders) are not
keys of this client: like librdkafka's keys, they reach the core as unknown
keys (their value, an object, written as `[object Object]`), which the core
lists as unused and otherwise ignores, so a builder given there is silently
not used. A serializer is a constructor argument,
`new KafkaProducer({ configs, keySerializer, valueSerializer })`, each an
object `{ serialize({ topic, headers, data }) }` (or `null`), whose
`serialize` may return a Promise, or it comes through Java's
`key.serializer` and `value.serializer`, which take a synchronous function
`({ configs, isKey }) => serializer`, such as `() => new StringSerializer()`, called once
with the whole configuration in place of Java's class and its `configure()`.
A class name, a serializer object or a class there throws `ConfigError`,
and so does a function that returns a Promise, which the constructor cannot
wait for: `await KafkaProducer.create(...)` takes the constructor's arguments
and awaits each such function, the key's first, before it builds the
producer. A constructor argument wins, and its config key is then ignored.
Every other key reaches the producer, the ones the function reads included,
so the producer lists a key it doesn't use, such as `schema.registry.url`, in
its one log note of unused settings.

**Schema Registry.** Keep `@confluentinc/schemaregistry`, its imports and its
calls, and upgrade it to its release that supports 4.x, which ships its own
copy of the client types and takes the one-object serde call. Older releases
import 1.x's `@confluentinc/kafka-javascript/types/kafkajs`, so a TypeScript
build that uses them with 4.x fails with `TS2307: Cannot find module` (or gets
`any` types under `skipLibCheck`). Serializing by hand and sending the bytes
keeps working with any release:

<!-- snippet: fragment -->
```js
const value = await serializer.serialize(topic, { fullName: 'John Doe' });
await (await producer.send(new ProducerRecord({ topic, key: Buffer.from('k'), value }))).get();
```

A serializer whose config function waits, as a Schema Registry one does to
fetch its schema, goes in `key.serializer` or `value.serializer` of
`KafkaProducer.create()`, which awaits it before the producer is built:

<!-- snippet: fragment -->
```js
const registered = await KafkaProducer.create({
  ...configs,
  'schema.registry.url': 'http://localhost:8081',
  'value.serializer': async ({ configs: given }) => {
    // Fetch the schema from given['schema.registry.url'], then return the serializer.
    await Promise.resolve(given['schema.registry.url']);
    return { serialize: ({ data }) => (data === null ? null : Buffer.from(JSON.stringify(data))) };
  },
});
await registered.close();
```

### The admin client

1.x's callback `AdminClient` (`Kafka.AdminClient.create(conf)`), the admin of
its KafkaJS-style API and KafkaJS's (`kafka.admin()`) become Java's `Admin`
(`@confluentinc/kafka-javascript/admin`). Three things change at every call
site:

- **A call returns its Result at once, not a Promise.** Each call is a plain
  method returning its `*Result` class, which holds a `KafkaFuture` per key
  (topic, group, partition, resource): `await result.values().get(topic).get()`
  for one key, `await result.all().get()` for all. A failure rejects `get()`
  with an `ExecutionError`, the key's own error its `cause`; one key's failure
  does not fail the others. Only `get()` wraps the failure: `whenComplete`
  and `toCompletionStage()` give the error itself.
- **Results and options are classes.** Options are `*Options` classes built
  with their fields, `new CreateTopicsOptions({ timeoutMs: 5000, validateOnly:
  true })`, or with Java's setters; the inputs are value classes too
  (`NewTopic`, `NewPartitions`, `ConfigResource`, `AclBinding`, ...), and a
  plain object in their place throws, with a hint.
- **Reads need `()`, except on data objects.** The seven `*Description`
  classes (`TopicDescription`, `ConsumerGroupDescription`, ...) are data
  objects, read through fields (`description.name`, `description.partitions`);
  every other class keeps Java's methods (`listing.name()`,
  `partitionInfo.leader()`, `config.get('retention.ms')`). Without the `()` a
  read returns the function and raises no error.

| 1.x / KafkaJS | 4.x | Note |
|---|---|---|
| `Kafka.AdminClient.create(conf)`, `kafka.admin()` then `await admin.connect()` | `Admin.create({ 'bootstrap.servers': 'host:9092' })` | Returns a `KafkaAdminClient`, ready at once; Java's keys (`AdminClientConfig`) |
| `admin.disconnect()` | `await admin.close()`, or `await using admin = Admin.create(...)` (Node.js 24 and later) | `close()` has no time limit, as on the producer; `close(timeout)` sets one. An admin client keeps Node running until `close()` closes it, or until it's garbage collected and destroyed: close every one |
| `createTopic({ topic, num_partitions, replication_factor, config }, timeout, cb)`, `createTopics({ topics: [{ topic, numPartitions, replicationFactor, configEntries }] })` | `createTopics([new NewTopic({ name, numPartitions, replicationFactor }).configs({ 'cleanup.policy': 'compact' })])` | 1.x's KafkaJS-style API and KafkaJS resolve `false` when a topic exists; here that topic's future fails with `TopicExistsError`. `validateOnly` and `timeoutMs` are `CreateTopicsOptions` |
| `deleteTopic(topic, timeout, cb)`, `deleteTopics({ topics })` | `deleteTopics(['orders'])`, or a `TopicCollection` of names or ids | One future per topic |
| `createPartitions(topic, total, timeout, cb)`, `createPartitions({ topicPartitions: [{ topic, count }] })` | `createPartitions({ newPartitions: { orders: NewPartitions.increaseTo(6) } })` | A `Map` or a plain object of topic to `NewPartitions`, under its name |
| `listTopics()` | `await admin.listTopics().names().get()` | A `Set` of names; `listings()` for `TopicListing`s, `new ListTopicsOptions({ listInternal: true })` for the internal ones |
| `describeTopics(topics, options, cb)`, `fetchTopicMetadata({ topics })` | `admin.describeTopics({ topicNames: ['orders'] })` then `topicNameValues()` | `TopicDescription` fields; each partition a `TopicPartitionInfo` with `partition()`, `leader()`, `replicas()`, `isr()` |
| `describeCluster()` | `describeCluster()`: `nodes()`, `controller()`, `clusterId()`, each a future | `Node` is a data object (`node.id`, `node.host`) |
| `listOffsets(partitions, options, cb)`, `fetchTopicOffsets(topic)`, `fetchTopicOffsetsByTimestamp(topic, ts)` | `listOffsets(new TopicPartitionMap([[tp, OffsetSpec.latest()]]))`, `OffsetSpec.earliest()`, `OffsetSpec.forTimestamp(ts)` | Keyed by `TopicPartition` in a `TopicPartitionMap`; each `ListOffsetsResultInfo`'s `offset()` and `timestamp()` are bigints, where 1.x gives numbers or strings |
| `listGroups(options, cb)`, `listGroups()` | `listGroups()` then `all()` | `GroupListing`s with `groupId()`, `type()`, `groupState()`, `protocol()` |
| `describeGroups(groups, options, cb)`, `describeGroups(groupIds)` | `describeConsumerGroups(['g'])` (KIP-848 and classic consumer groups), `describeClassicGroups(['g'])` | `ConsumerGroupDescription` fields, members as `MemberDescription`s |
| `deleteGroups(groups, options, cb)`, `deleteGroups(groupIds)` | `deleteConsumerGroups(['g'])` | One future per group |
| `listConsumerGroupOffsets(...)`, `fetchOffsets({ groupId, topics })` | `listConsumerGroupOffsets('g')` then `partitionsToOffsetAndMetadata().get()` | A `TopicPartitionMap` of `OffsetAndMetadata`; several groups through `{ groupSpecs }` |
| `setOffsets({ groupId, topic, partitions })`, `resetOffsets(...)` | `alterConsumerGroupOffsets({ groupId: 'g', offsets: new TopicPartitionMap([[tp, new OffsetAndMetadata(42n)]]) })` | Resetting to the earliest or latest offset is `listOffsets` then `alterConsumerGroupOffsets`, as in Java |
| `deleteRecords(delRecords, options, cb)`, `deleteTopicRecords({ topic, partitions: [{ partition, offset }] })` | `deleteRecords(new TopicPartitionMap([[tp, RecordsToDelete.beforeOffset(42n)]]))` | `lowWatermark()` of each `DeletedRecords` is a bigint |
| `describeConfigs({ resources: [{ type, name, configNames }] })` | `describeConfigs([new ConfigResource({ type: ConfigResource.Type.TOPIC, name: 'orders' })])` | A `ConfigResourceMap` of futures of `Config`; `config.get(name)` gives a `ConfigEntry` |
| `alterConfigs({ resources })` | `incrementalAlterConfigs(new ConfigResourceMap([[resource, [new AlterConfigOp({ configEntry, operationType: AlterConfigOp.OpType.SET })]]]))` | Java 4.4's `Admin` has no `alterConfigs`: use `incrementalAlterConfigs`; `ConfigResourceMap` is the only map taken |
| `createAcls({ acl })`, `describeAcls(filter)`, `deleteAcls({ filters })` | `createAcls([new AclBinding({ pattern, entry })])`, `describeAcls(filter)`, `deleteAcls([filter])` | `ResourcePattern`, `AccessControlEntry` and their filters (`common/resource`, `common/acl`); results keyed by `AclBindingMap` / `AclBindingFilterMap` |
| a hand-written admin mock | `new MockAdminClient()`, or `MockAdminClient.create()`'s `Builder` | The core's own mock: `addTopic`, `updateEndOffsets`, ... A call Java's mock does not implement fails its futures with `UnsupportedOperationError`, where Java's mock throws |

Maps keyed by value classes are classes of their own *(js-only)*, as
`TopicPartitionMap` is: `UuidMap`, `TopicPartitionReplicaMap`,
`ConfigResourceMap`, `AclBindingMap`, `AclBindingFilterMap`,
`ClientQuotaEntityMap` and the set `MemberToRemoveSet`. Their `keys()` are
the key objects, `get()` with an equal new key finds the entry, and `size`
is a property, as on `Map`.
`README.md` ("The admin client") is the reference, and
`examples/admin/` has one example per call.

### Calls and arguments

| 1.x / KafkaJS | 4.x | Note |
|---|---|---|
| positional arguments, `send(record, callback)` | one object of Java's names, `send({ record, callback })`, or the value on its own for a one-parameter form, `send(record)`, `close(5000)` | A second argument is refused with `IllegalArgumentError`, never dropped |
| `undefined` for "not given" | leave the key or the argument out; `null` is Java's null | `undefined` as a value throws `TypeError` naming the parameter (`"value must not be undefined. Pass null for Java's null, which sends a tombstone."`), except in a configuration, where it leaves the key out |
| timeouts in milliseconds, `-1` for "forever" | milliseconds or a `Temporal.Duration`; `Infinity` for no limit, `0` for "don't wait" | A negative timeout throws `IllegalArgumentError` |
| keys and values: `Buffer`, string | `Uint8Array` (a `Buffer` is one), or a string with `new StringSerializer()` | Not copied: don't write to, transfer or resize a key or value until the Promise from `send()` settles (1.x copies a plain Buffer inside `send()`, with librdkafka's `RK_MSG_COPY`); awaiting `send()` is enough, and a serializer returns a new Buffer for each record. A key or value read back from the client is a `Buffer` |

## 2. Not offered, by design

| 1.x / KafkaJS | Why | Instead |
|---|---|---|
| a KafkaJS-style API in the same package | 4.x has one API, Java's | the Java-shaped API of this guide |
| `connect()`, `disconnect()`, `run()` helpers, events | a client is ready once constructed, as in Java; Java has no event emitter | construct it; `close()`; the callback and the futures |
| the consumer's `run()`, `eachMessage`, `eachBatch`, `partitionsConsumedConcurrently`, `stop()`, flowing `consume()` and its `'data'` events | Java's consumer has none: the app calls `poll()` in its own loop | a `poll()` loop (Section 1), ended with `wakeup()` before `close()` |
| a producer `poll()` / `setPollInterval()` | callbacks run on the JavaScript thread without polling | delete the call |
| KafkaJS's transaction object, `producer.transaction()` with its own `send()`, `sendBatch()`, `sendOffsets()`, `commit()`, `abort()` and `isActive()` | Java's transactions are calls on the producer | the five calls on the producer (Section 1, Transactions) |
| a timeout per transaction call | Java's calls take none: `max.block.ms` bounds each | set `max.block.ms`, which bounds each call's work with the broker; a commit or abort that has succeeded then waits, with no time limit, for its records' callbacks, so make every send callback settle |
| `sendOffsets()` by group id, or with the consumer object | Java takes the consumer's group metadata | `sendOffsetsToTransaction({ offsets, groupMetadata: consumer.groupMetadata() })` |
| `error_cb`, `dr_cb`, `stats_cb`, `oauthbearer_token_refresh_cb`, `rebalance_cb`, `offset_commit_cb` config callbacks | no config value is a callback, as in Java | an operation's error rejects its call or fails its future; deliveries go to each `send()`'s callback; `stats_cb`'s statistics are `metrics()`, read when called (Section 1); 1.x's `rebalance_cb` becomes a listener passed to `subscribe()`, and `offset_commit_cb` the callback of `commitAsync()` (Section 1). A custom OAuth token callback has no replacement until the core has a token hook |
| a `logger` option | the core logs on its own | `RUST_LOG` for the core, `NODE_DEBUG=confluent_kafka` for the binding |
| `producer.sendBatch()`, a producer queue length | the core batches and applies backpressure itself (`max.block.ms`) | `send()` in a loop, then `flush()` |
| 1.x's `types/kafkajs` type definitions | the package ships the types of its own API | import the types from the package paths |
| more than one copy of the package in an app | classes are told apart with plain `instanceof` | install it once (`npm ls @confluentinc/kafka-javascript`, `npm dedupe`): "The client supports one copy of the package in an app. If `node_modules` holds two versions, calls that take the client's classes can fail." |
| clients in worker threads | a worker that ends with its client still open may crash the whole process | "The preview doesn't support clients in worker threads. Create clients in the main thread, and send plain data to and from workers." (`README.md`, Limitations, shows how to turn a record and its `Headers` into plain data) |

## 3. Not available yet

| Feature | Comes with |
|---|---|
| The classic consumer group protocol (`group.protocol: 'classic'`, Java's default), and with it `enforceRebalance()` | a later release of the Rust core: the consumer has the KIP-848 protocol only |
| `clientInstanceId()`, on the producer and the consumer; the consumer's `registerMetricForSubscription()` and `unregisterMetricFromSubscription()`; `MockConsumer`'s `schedulePollTask()`, `setClientInstanceId()`, `disableTelemetry()`, `injectTimeoutException()` and `addedMetrics()` | the Rust core's C API, which has no entry points for them yet |
| The admin calls the C API has no entry point for: the Raft voter, metadata quorum, metrics and telemetry calls, `unregisterBroker`, and the share-group and streams-group calls | the Rust core's C API |
| Schema Registry | the release of `@confluentinc/schemaregistry` that supports 4.x |
| Musl (Alpine), Linux arm64 and Windows packages | later releases; build from source until then |

## 4. Available here and not in 1.x or KafkaJS

- Java's `KafkaFuture` for every send: `get()`, `get(timeout)`, `getNow()`,
  `thenApply()`, `whenComplete()`, `toCompletionStage()`, `allOf()`,
  `completedFuture()`, `isDone()`; a future nobody waits on raises no
  unhandled rejection.
- Java's error hierarchy as classes, with `cause` chains, checked with
  `instanceof`, and Java's messages word for word.
- TypeScript declarations of every form: one overload signature per Java form,
  so `tsc` rejects a set of parameters Java has no form for.
- `await using` closes a producer, a consumer or an admin client (`[Symbol.asyncDispose]`).
- Java's whole `Admin`, 45 calls, each returning its Result at once with a
  `KafkaFuture` per key, and Java's `MockAdminClient`, the client's own mock.
- `Temporal.Duration` timeouts, beside milliseconds.
- Java's config constants (`ProducerConfig`, `SslConfigs`, `SaslConfigs`,
  `SecurityConfig`) with Java's documentation strings.
- A delivery callback that returns a Promise, which the producer awaits before
  the record's future completes.
- Java's `MockProducer`, the client's own mock, for tests: `history()`,
  `completeNext()`, `errorNext()`, its transactions and their state, and an
  error to throw from each call.
- Java's metrics, `producer.metrics()`, by `MetricName`; Java's
  `partitionsFor()`.
- Java's error payloads as getters (`err.unauthorizedTopics()`), and
  `TopicPartitionMap` / `TopicPartitionSet` for maps and sets keyed by
  partition.
- A rebalance listener or commit callback that returns a Promise, which the
  call that runs it awaits, and `await KafkaConsumer.create(...)` for
  deserializers whose config function waits.
- Java's `MockConsumer`, the client's own mock: `addRecord()`, `rebalance()`,
  `losePartitions()`, the offset updates and an error to throw from `poll()`.

## 5. Same code, different result

These need no code change, which is why they are dangerous: the same source
behaves otherwise.

| Behaviour | 1.x / KafkaJS | 4.x | Consequence on port |
|---|---|---|---|
| `await send()` | resolves on delivery, with the metadata (KafkaJS-style API, KafkaJS) | resolves on acceptance, with a `KafkaFuture` | Code that treats "resolved" as "delivered" loses records silently on a later failure (Read this first) |
| Keyed record → partition | murmur2 (KafkaJS-style API, KafkaJS); CRC-32 (node-rdkafka style) | CRC-32 | The same key lands on another partition; set `partitioner.type: 'Murmur2RandomPartitioner'` (Read this first) |
| A `Buffer` key or value changed after `send()` | the bytes at the call are sent: 1.x copies a plain Buffer inside `send()` (`RK_MSG_COPY`) | the client reads the Buffer after `send()` returns, until its Promise settles | A Buffer reused or written to before `send()` settles sends other bytes; await `send()` first, and have a serializer return a new Buffer for each record |
| 64-bit values (`RecordMetadata.offset`, `.timestamp`, a consumed record's `offset` and `timestamp`; the admin client's offsets, timestamps, producer ids and sizes) | numbers (callback API) or strings (KafkaJS-style API) | `bigint`s, Java's `long`, exact at every value | `offset === 0` is false for `0n`, and arithmetic mixing a `bigint` and a number throws `TypeError`; `JSON.stringify` writes them as decimal strings |
| Keyless record → partition | round-robin or random | a sticky partition chosen by load (KIP-794) | Another distribution and batching |
| A lone surrogate in a string key, value, header key or config value, or a SCRAM password | written as U+FFFD (`Buffer.from`) | written as `?`, as Java's `String.getBytes(UTF_8)` writes it; a topic name and the admin calls' other strings are still written as U+FFFD | Other bytes on the wire for a malformed string; well-formed strings encode the same |
| `enable.idempotence` unset | off (librdkafka, KafkaJS) | on, as in Java, unless a conflicting setting turns it off | `acks` is `all` and retries keep each partition's order, as Java's producer does by default |
| `close()` with no timeout | — | waits without a time limit, as Java's `close()`: on the producer for the records already sent, on the admin client for the calls in flight | Shut down with `close(timeout)` when the process must end in time |
| An admin call's result | a Promise of the outcome | its Result, at once, a `KafkaFuture` per key; the future's outcome arrives on a later turn of the event loop, so right after the call `isDone()` is `false` and `getNow()` returns its argument, even on `MockAdminClient` | Await `future.get()`; do not read `isDone()` or `getNow()` right after the call |
| `createTopics` for a topic that exists | resolves `false` (KafkaJS-style API, KafkaJS) | that topic's future fails with `TopicExistsError` (`get()` rejects with an `ExecutionError` whose `cause` it is) | Catch the error per topic, or check `listTopics()` first |
| A delivery callback that throws, or whose Promise rejects | — | the producer logs it, as Java's does, and it reaches no caller; the record's future still completes with its delivery result. The exception is the callback a serializer's `ApiError` runs inside `send()`: its throw or rejection rejects `send()`, as Java's `onCompletion` throws out of `send()` there | Report errors from the callback yourself |
| Inside a callback: `flush()`, `close()`, or awaiting a record's future | — | in one of a `KafkaProducer`'s own callbacks, before or after its first `await`, waiting for its turn or not, `flush()` rejects with Java's `KafkaError` and `close()` closes at once as `close({ timeout: 0 })`, as Java's do, failing the records still pending with "Producer is closed forcefully."; `close()` resolves before the producer has finished closing, and its warning goes to `process.emitWarning`. A timer the callback starts is refused too while the callback is pending. The futures of the callback's own record and of the records sent after it complete only once their callbacks ran, so awaiting one there waits for the callback and can hang | Do not wait on the same producer from inside its callback |
| A callback Promise that never settles | — | has no time limit, as in Java: it holds its record's future, the callbacks of the records after it, `flush()` and `close()`, `close({ timeout })` included, and a `commitTransaction()` or `abortTransaction()` that covers it | Make every callback settle |
| An `AsyncLocalStorage` store in a delivery callback, a `whenComplete` action or a `thenApply` function | — | when the callback runs later, from the event loop or inside a later `send()`, the store of the code that runs it, not the `send()`'s; code the call runs itself, such as a function registered on a future already done, and code after `await future.get()` keep the caller's | Bind with `AsyncResource.bind`, at `send()`, the work the callback calls that needs the caller's context, not the callback as a whole, which would lose `flush()`'s refusal and `close()`'s `close({ timeout: 0 })` after its first `await` |
| A delivery callback that returns a Promise, or any value but `undefined` (`() => sent.push(id)` returns a number) | — | the result is awaited, and callbacks run one at a time, in completion order, as Java's do: a later record's callback starts only once an earlier one's result settled | A slow callback holds back the ones after it; hand slow work off without awaiting it in the callback, and return nothing from a callback that need not be awaited |
| A Rust panic in the core | — | reaches the caller unchanged, as the error of the call it happened in | Close that client and create a new one |
| `TimeoutError` | one class | two: the root's (Java's `java.util.concurrent.TimeoutException`), which a timed `future.get(timeout)` rejects with, and `common/errors`' Kafka `TimeoutError`, which a delivery or `max.block.ms` timeout fails a record with (the `cause` of `get()`'s `ExecutionError`, and the callback's `exception`) | Check the class you mean; neither is the `DOMException` of `AbortSignal.timeout()` |
| A serializer that throws | the error is thrown or rejected as it is | as Java's `KafkaProducer`: an `ApiError` goes to the callback, with -1 metadata, and fails the future `send()` resolves to; a `TypeError` rejects as a `SerializationError` ("Can't convert key of class …"), the `TypeError` its `cause`; anything else rejects as it is | Check the callback or the future for an `ApiError` from a serializer, and `e.cause` for the `TypeError` |
| A `MockProducer` callback whose Promise rejects | — | the callback's error, as a throw is: the record's own `send()` with `autoComplete`, and `flush()`, reject with it; after `completeNext()` / `errorNext()` the next `send()`, `flush()` or `close()` does, once, `flush()` still flushing first. The mock's callbacks run one at a time, as the producer's do: one that waits for its turn behind an earlier callback's Promise runs after `completeNext()` / `errorNext()` returned, and its throw is kept the same way. A `close()` inside a callback the core runs in its drain, before its first `await`, does not wait for the callbacks; after it, or in a callback that waited for its turn, `close()` waits for that callback, and a `flush()` there does too, unless a flush error is set, which it rejects with at once, so a callback that awaits either otherwise never settles: the mock makes no check of `KafkaProducer`'s, as Java's mock doesn't. With `autoComplete`, a `send()` from a callback's synchronous part settles after its own callback, which runs in its turn once the outer one settled, so a callback that awaits it never settles | A test sees the callback's failure; await `flush()` or `close()` to collect it |
| A consumed key or value kept after its batch | — | a `Buffer` over the memory the client fetched, so a value you keep holds that whole fetch in memory; on Electron the client copies each key and value | Copy a value you keep for long with `Buffer.from(value)` |
| `commitAsync()` awaited | — | settles once the core has taken the commit, before the broker answers; the broker's answer goes to its callback, run inside the next waiting call | Await `commitSync()` when the commit must have reached the broker |
| A rebalance listener's Promise | — | awaited: the call that delivers the listener, and the rebalance, wait until it settles, with no time limit | Make every listener finish; a listener that awaits the `poll()` that runs it, or the poll loop's next round, never settles |
| A deserializer that throws | — | `poll()` returns the records before it, or rejects with `RecordDeserializationError`, and the consumer seeks back, so each later poll fails on that record again until the app seeks past it, `seek({ partition: e.topicPartition(), offset: e.offset() + 1n })` | Handle `RecordDeserializationError` in the poll loop |
| A `poll()` with an awaited deserializer | — | the core has answered its poll while the deserializer's Promise is pending, so another call on the consumer goes through meanwhile, and `position()` answers past the whole batch *(deviation, accepted)* | Make no other call on the consumer while a `poll()` is pending |
| A send outside a transaction, before `initTransactions()` or between a commit or abort and the next `beginTransaction()` | refused, the record not taken (1.x); written at once, outside the transaction (KafkaJS's `producer.send()`) | rejects with `IllegalStateError` ("Cannot add partition … to transaction …"), as Java's does, but the record is appended anyway and is committed with the first later transaction that writes to its partition, its callback running then; until then a commit that doesn't write there waits for it and rejects with `TimeoutError` after `max.block.ms`, an abort fails the record, and `close()` waits until it expires | Don't send it again: it may be written twice |
| `beginTransaction()` not awaited | — | a send made before it resolved can reach the producer before the transaction has begun, and is then a send outside a transaction | Await `beginTransaction()` |
| A send whose Promise has not resolved when `commitTransaction()` is called | — | it may be left out: one that reaches the producer after the commit is a send outside a transaction (above) | Await the sends (`Promise.all`) before the commit |
| A transaction call made while another is pending | — | rejects with `ConcurrentModificationError` "Transactional methods of KafkaProducer are not safe for concurrent access.", except while a commit or abort that has succeeded waits for its callbacks | Await each call before the next |
| A transaction call inside a send callback | — | each of the five rejects at once with a `KafkaError` naming it ("KafkaProducer.commitTransaction() invocation inside a callback is not permitted because it may lead to deadlock."), before or after the callback's first `await`, and nothing changes | Make the call once the callback has returned |
| String keys and values without a serializer | strings sent as UTF-8 | a string key or value throws `TypeError` pointing to `StringSerializer`, which encodes it as Java's does | Pass `keySerializer: new StringSerializer()` / `valueSerializer: new StringSerializer()` (or the config keys), or `Uint8Array`s |

`README.md` is the reference for the rest of the producer's and the consumer's
API, and
`CHANGELOG.md` lists each change in the release where it lands.
