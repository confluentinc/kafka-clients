# RFC: .NET client API

- **Status:** Draft
- **Audience:** users of Confluent's .NET client

## Summary

The .NET client is a thin binding over the C API of the [Rust client](rust.md). It is the next major version of the `Confluent.Kafka` NuGet package, which is built on librdkafka today.

Like the Rust client, its API is the Apache Kafka Java client's API. Java decides the content: the classes, methods, parameters, types, defaults and behaviour. .NET decides only the form: PascalCase names, interfaces with an `I` prefix, `IDisposable` for closing, and an async peer of every client, whose methods return a `Task` and take a `CancellationToken`. Best practice and guidance for using the Apache Kafka Java client also apply to the .NET client.

Where .NET cannot express what Java does, or following Java would make the client much harder to use, the .NET client deviates from Java. Each deviation is written down, with its reason, in the rules described under [API shape](#api-shape).

## Distribution

* **Package:** published to NuGet as `Confluent.Kafka`, version 4.4.0 and later. It shares the package id with the librdkafka-based 2.x versions, so a project gets one of the two for its whole dependency graph.
* **Install:** `<PackageReference Include="Confluent.Kafka" Version="4.4.0-*" />` while 4.4.0 is a pre-release
* **Import:** one namespace per Java package, e.g. `using Confluent.Kafka.Producer;`
* **.NET:** .NET 10, and .NET Framework 4.6.2 or later on Windows. Other runtimes, such as .NET 8 and 9, get the package's .NET Standard 2.0 assembly, which runs there but is not supported. Native AOT is supported on .NET 10.
* **Native libraries:** the Rust core is in the package, for Linux (glibc 2.28 or later, x64 and arm64), macOS (arm64) and Windows (x64 and x86). There is no native library for macOS x64, Windows arm64 or musl-based Linux (Alpine) yet.

## API shape

The client follows the rules in this repository's `dotnet/CLAUDE.md`, next to the Rust translation rules. A Roslyn analyzer compares every public type and member with Java's public API, read from the Kafka source, and fails the build on a difference. The differences that are kept on purpose are listed, each with its reason. The error classes and the config-key constants are generated from the Java source.

At the API level the key points are:

* **Java's API with Java's overloads.** C# has overloading, so each Java overload is a C# overload with Java's name in PascalCase, and Java's parameter names and order.

* **A sync client and an async client.** Each client class has an async peer with the same methods, named `Async` + the class name, in the same namespace. On the async peer, a method that waits returns a `Task` and takes a `CancellationToken`.

* **Typed exceptions.** Each Java exception class is a .NET exception class with Java's name and Java's parent, so you catch errors by class.

* **One future type.** Every future the package hands out is a `KafkaFuture<T>` (sync) or an `AsyncKafkaFuture<T>` (async), with Java's `KafkaFuture` methods.

* **`null` is Java's `null`.** Nullable reference types are enabled, so a parameter's type shows whether Java accepts `null` there.

* **No copy of keys and values.** A serializer returns a `ReadOnlyMemory<byte>`, which the producer reads in place, and the core writes it once into the record batch, as Java does. A deserializer gets a `ReadOnlySpan<byte>` over the fetched batch. Header values are copied once, on both paths.

## Relationship to the Rust core

The .NET client does no Kafka protocol work of its own. Every call on `KafkaProducer`, `KafkaConsumer` and `KafkaAdminClient`, and on the mock clients, goes through the Rust core's C API. So the .NET client behaves as the core does, and a fix in the core reaches .NET without a change in .NET.

The value types, the `*Options` and `*Result` classes, the errors and the serializers are plain C#, translated from their Java source.

## The .NET client interface

### Naming conventions

The names in Java have a clear mapping to their equivalents in .NET. The following table gives some examples:

| Java | .NET |
|---|---|
| `package org.apache.kafka.clients.consumer` | `namespace Confluent.Kafka.Consumer` |
| `package org.apache.kafka.common.header` | `namespace Confluent.Kafka.Common.Header` |
| `class ProducerRecord<K, V>` | `class ProducerRecord<TKey, TValue>` |
| `interface Producer<K, V>` | `interface IProducer<TKey, TValue>` |
| `method offsetsForTimes(timestampsToSearch)` (camelCase) | `OffsetsForTimes(timestampsToSearch)` (PascalCase) |
| getter `Uuid.getMostSignificantBits()` | `GetMostSignificantBits()`, `get` kept |
| getter `TopicPartition.topic()` | `Topic()`, a method, not a property |
| `const ConsumerRecord.NO_TIMESTAMP` | `const ConsumerRecord<TKey, TValue>.NO_TIMESTAMP`, Java's spelling |
| `class TopicAuthorizationException` | `class TopicAuthorizationException` |
| `commitSync()` / `commitAsync()` | `Commit()` / `CommitAsync()` |
| `null`, `Optional.empty()` | `null` |
| `java.time.Duration` | `TimeSpan` |
| `Collection<T>` / `Set<T>`, `List<T>`, `Map<K, V>` | `IReadOnlyCollection<T>`, `IReadOnlyList<T>`, `IReadOnlyDictionary<TKey, TValue>` |
| `AutoCloseable` | `IDisposable` and `IAsyncDisposable` (`using`, `await using`) |
| `toString()`, `equals()`, `hashCode()` | `ToString()`, `Equals()`, `GetHashCode()` |
| `iterator()`, `count()` | `GetEnumerator()` (`foreach`), `Count()` |

- Each type lives in the namespace of its Java package: drop `org.apache.kafka.` and `clients.`, write each segment in PascalCase, and prefix `Confluent.Kafka.`. The Java built-in exceptions (`IllegalArgumentException`, `IllegalStateException`, `TimeoutException`, `ExecutionException`, …) are in the root `Confluent.Kafka` namespace.
- `is`, `has` and `should` are kept like `get`: `IsDone()`, `HasOffset()`, `ShouldValidateOnly()`.
- Java's `commitSync` is `Commit`, as Python's is `commit()`, since `CommitSync` would put "Sync" on the async consumer. Java's `commitAsync` keeps its name.
- No class has an `==` or `!=` operator, so `==` compares references, as Java's does. `Equals` compares values exactly where Java's `equals` does.
- A Java enum's methods are extension members in a static class named after the enum plus `Methods`: `ScramMechanismMethods.FromMechanismName(…)`, or `ScramMechanism.FromMechanismName(…)` in C# 14.
- A Java interface's `default` method is an extension method, and an interface named `I<Interface>With<Method>` lets you replace it. For example, Java's `ConsumerRebalanceListener.onPartitionsLost` calls `onPartitionsRevoked` unless the listener implements `IConsumerRebalanceListenerWithPartitionsLost`.

### Sync and async clients

Each client class has an async peer in the same namespace:

| Java | Sync | Async |
|---|---|---|
| `Producer`, `KafkaProducer`, `MockProducer` | `IProducer`, `KafkaProducer`, `MockProducer` | `IAsyncProducer`, `AsyncKafkaProducer`, `AsyncMockProducer` |
| `Consumer`, `KafkaConsumer`, `MockConsumer` | `IConsumer`, `KafkaConsumer`, `MockConsumer` | `IAsyncConsumer`, `AsyncKafkaConsumer`, `AsyncMockConsumer` |
| `Admin`, `KafkaAdminClient`, `MockAdminClient` | `IAdmin`, `KafkaAdminClient`, `MockAdminClient` | `IAsyncAdmin`, `AsyncKafkaAdminClient`, `AsyncMockAdminClient` |

- On an async class, a method returns a `Task` (a `ValueTask` for `Send`) when it waits for the Rust core. This covers every method that blocks in Java, and the consumer methods that hand work to the core's background task (for example `Assign`, `Seek` and `Pause`). Reads of local state (for example `Assignment()`, `Paused()` and `Metrics()`), `Wakeup()` and `EnforceRebalance()` stay synchronous.
- Method names have no `Async` suffix: the class says whether a method is async. So `Commit` waits for the broker on both consumers, and `CommitAsync` does not.
- Every `Task`-returning method takes a last, optional `CancellationToken`. Cancelling it ends the caller's wait with `OperationCanceledException`. It does not undo what the core has started: a cancelled `Poll` wakes the consumer up and ends once the poll has ended.
- The admin operations return their result at once on both classes, as Java's do, and you wait on the futures it holds.
- `KafkaProducer`, `AsyncKafkaProducer`, `KafkaConsumer` and `AsyncKafkaConsumer` are built by a static `Create` method, with the parameters of Java's constructor, instead of by a constructor: building a client may await a serializer's `Configure`, which a constructor cannot do. On the async classes `Create` returns a `Task`. The admin clients are built by `Admin.Create` and `AsyncAdmin.Create`, as Java's by `Admin.create`. The mock clients keep their constructors.

### Callbacks and threads

- The `Send` callback runs on the producer's background completion thread. Callbacks run one at a time, in completion order, before the record's future completes. There is no producer `Poll()`.
- On `KafkaConsumer`, the rebalance listener and the `CommitAsync` callback run on the caller's thread, inside a call to the consumer. As in Java, the listener runs inside `Poll()`, `Unsubscribe()` or `Close()`, and the commit callback inside a later call such as `Poll()`, `Commit()` or `Close()`. The rebalance does not move on until the listener returns.
- On `AsyncKafkaConsumer`, they run on the consumer's own background thread while the awaited call waits. A listener method or commit callback may return a `Task` (`IAsyncConsumerRebalanceListener`, `IAsyncOffsetCommitCallback`), and the rebalance waits for that `Task`.
- A listener may call back into its consumer directly, as in Java: `Commit()`, `Seek()`, `Position()`, `Committed()`, `Assignment()`, and so on. Inside a listener, `Poll`, `Subscribe`, `Unsubscribe`, `Assign`, `Subscription` and `Close` throw `ConcurrentModificationException`.
- On `IAsyncProducer`, `Send` also takes an `IAsyncCallback`, whose `OnCompletion` returns a `Task`. Later completions of the producer wait until that `Task` ends.
- `KafkaProducer` and `KafkaAdminClient` are thread-safe. `KafkaConsumer` is not: a call while another thread is inside it throws `ConcurrentModificationException`. `Wakeup()` and `Metrics()` work from any thread, as in Java. `Dispose()` from another thread does not throw either: it wakes the consumer up, waits for the call in progress, then closes it.

### Overloaded methods

C# has overloading, so Java's overloads stay overloads, with Java's names, parameter names and parameter order. For example, Java's `KafkaConsumer.commitSync` has four overloads:

```java
void commitSync();
void commitSync(Duration timeout);
void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets);
void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout);
```

The .NET equivalent on `IConsumer` is four overloads:

```csharp
void Commit();
void Commit(TimeSpan timeout);
void Commit(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets);
void Commit(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets, TimeSpan timeout);
```

On `IAsyncConsumer` each one returns a `Task` and ends with `CancellationToken cancellationToken = default`.

- No method has an optional parameter other than that last `CancellationToken`. A default value is compiled into each caller, so a parameter that Java adds later becomes a new overload, and code built against an earlier release keeps working.
- Java's `Properties` overloads are the `Map` overloads: one `IReadOnlyDictionary<string, object?>`.
- Java's deprecated methods and overloads are not translated. For example, there is no consumer `Close(TimeSpan)`: pass `Close(CloseOptions.Timeout(…))` instead.
- Java's overloads that take a `java.util.regex.Pattern` are not translated: see [Consumer interface](#consumer-interface).

### `null`

Java's `null` is C#'s `null`, and the project is built with nullable reference types enabled:

| Java | .NET | Result |
|---|---|---|
| `consumer.close()` | `consumer.Close()` | closes with the default options |
| `consumer.close(null)` | `consumer.Close(null)` (a compiler warning) | Java throws `NullPointerException`; .NET throws `ArgumentNullException` |
| `new ProducerRecord<>("t", null, null, v)` | `new ProducerRecord<string, string>("t", null, null, v)` | the producer picks the partition |

- A parameter's type shows whether `null` is allowed: `int? partition`, `ICallback? callback`, but `CloseOptions option`. So the compiler warns about a `null` that Java would reject.
- Where Java throws `NullPointerException` for a `null`, .NET throws `ArgumentNullException`. Where Java checks for `null` itself and throws something else, .NET throws the same class with Java's message. Where Java gives `null` a meaning, `null` keeps it.
- Java's `Optional<T>`, `OptionalInt` and `OptionalLong` are nullable: `int? LeaderEpoch()`.

### Getters and setters

- A Java getter stays a method: `record.Topic()`, `metadata.Offset()`. There are no properties, apart from the ones a .NET interface or `System.Exception` requires, such as `IReadOnlyCollection<T>.Count` (implemented explicitly beside Java's `Count()`) and `Message`. There are no public fields apart from constants.
- A getter and a setter that share one Java name are two overloads. For example, `AbstractOptions.timeoutMs()` / `timeoutMs(Integer)` become `options.TimeoutMs()` / `options.TimeoutMs(5000)`. The setter returns what Java's returns, so Java's setter chain works: `new CreateTopicsOptions().ValidateOnly(true).TimeoutMs(5000)`.
- A public Java field that is not `final` is a setter method named after the field: Java's `mockProducer.sendException = e` is `mockProducer.SendException(e)`.

### Error handling

.NET can express Java's exception hierarchy, so every Java exception class has a .NET class with Java's name and Java's parent. Java's `KafkaException` is `Confluent.Kafka.Common.KafkaException`, which derives from `System.Exception`. You catch an error by its class:

```csharp
using Confluent.Kafka.Common.Errors;

try
{
    consumer.Commit();
}
catch (RetriableException)
{
    // retry
}
```

- There is no error code and no `IsRetriable`: the class is the test. A class Java adds later derives from its Java parent, so existing `catch` clauses keep catching it.
- Each exception class lives in the namespace of its Java package: `TopicExistsException` in `Confluent.Kafka.Common.Errors`, `CommitFailedException` in `Confluent.Kafka.Consumer`. Two classes can share a name in two namespaces, as in Java: `Confluent.Kafka.Consumer.OffsetOutOfRangeException` and `Confluent.Kafka.Common.Errors.OffsetOutOfRangeException`.
- The Java built-in exceptions are in the root `Confluent.Kafka` namespace. Each derives from a .NET built-in, so plain .NET code catches it too: `IllegalArgumentException` is an `ArgumentException`, `IllegalStateException` an `InvalidOperationException`, `UnsupportedOperationException` a `NotSupportedException`, and `Confluent.Kafka.TimeoutException` a `System.TimeoutException`. As in Java, they are not `KafkaException`s. Name a `TimeoutException` in full: Kafka's own is `Confluent.Kafka.Common.Errors.TimeoutException`.
- `Message` is Java's `getMessage()`, and `InnerException` is Java's `getCause()`.
- An exception that your own code throws comes out of the client in one of three ways:
  - from a rebalance listener, out of the consumer call that ran the listener. A `KafkaException` comes out as the same object. Anything else is wrapped in `KafkaException("User rebalance callback throws an error")`, or in `KafkaException("Failed to close kafka consumer")` from `Close()`, as in Java;
  - from a commit callback, out of the consumer call that ran it: as the same object from `Commit()` and `CommitAsync()`; from `Poll()`, a `KafkaException` as the same object and anything else wrapped in a `KafkaException`; from `Close()`, wrapped in `KafkaException("Failed to close kafka consumer")`;
  - from a `Send` callback, nowhere: it is logged, and it changes neither the record's outcome nor its future.

  A deserializer's exception is the `InnerException` of the `RecordDeserializationException` that `Poll` throws: see [Consumer interface](#consumer-interface).

### Futures

Every future the package hands out is a `KafkaFuture<T>` on a sync client, or an `AsyncKafkaFuture<T>` on an async client, both in `Confluent.Kafka.Common`. They have Java's `KafkaFuture` methods: `Get`, `GetNow`, `ThenApply`, `WhenComplete`, `AllOf`, `CompletedFuture`, `Cancel`, `IsDone`, and so on. `Get` returns a `Task<T>` on `AsyncKafkaFuture<T>`. The non-generic `KafkaFuture` and `AsyncKafkaFuture` are Java's `KafkaFuture<Void>`.

```csharp
try
{
    result.Values()["my-topic"].Get();
}
catch (ExecutionException e) when (e.InnerException is TopicExistsException)
{
    // the topic is already there
}
```

- `Get()` on a failed future throws `Confluent.Kafka.ExecutionException`, as Java's `get()` throws `ExecutionException`. The error itself is `e.InnerException`. A cancelled future throws `OperationCanceledException`.
- `Get(timeout)` throws `Confluent.Kafka.TimeoutException` when the time runs out. `Get(cancellationToken)` ends only the caller's wait, not the operation.
- The future that `Send` returns is a `KafkaFuture` too, so it also has `ThenApply` and `WhenComplete`, which Java's `Future<RecordMetadata>` lacks.
- A `ThenApply` function or a `WhenComplete` action runs on the thread that completes the future, which is the client's own background thread: the producer's completion thread, or the admin client's thread. On a future that has already completed, it runs inside the `ThenApply` or `WhenComplete` call, on the caller's thread.
- Java's `BaseFunction` and `BiConsumer` are delegates, so you pass a lambda, as in Java.

### Serializers and deserializers

Java's `Serializer` and `Deserializer` are interfaces, and so are .NET's. Java's `default` methods are interfaces that extend them:

```csharp
public interface ISerializer<T>
{
    ReadOnlyMemory<byte>? Serialize(string topic, T? data);
}

public interface IDeserializer<T>
{
    T? Deserialize(string topic, ReadOnlySpan<byte> data);  // data is valid only during the call
}
```

- To read the headers, implement `ISerializerWithHeaders<T>` or `IDeserializerWithHeaders<T>`. To be configured, implement `ISerializerWithConfigure<T>` or `IDeserializerWithConfigure<T>`. Java's `close()` is `IDisposable`: the client disposes a serializer that implements it.
- `Confluent.Kafka.Common.Serialization` has Java's built-in serializers and deserializers, with Java's names: `StringSerializer`, `ByteArraySerializer`, `IntegerSerializer`, `LongSerializer`, `ShortSerializer`, `FloatSerializer`, `DoubleSerializer`, `BooleanSerializer`, `UUIDSerializer` (for `Guid`), `VoidSerializer`, `ReadOnlyMemorySerializer` (Java's `ByteBufferSerializer`), the matching deserializers, and `Serdes`.
- The async clients take `IAsyncSerializer<T>` and `IAsyncDeserializer<T>`, whose methods return a `ValueTask` and take the `CancellationToken` of the `Send` or `Poll` they serve. Each built-in has an async class: `AsyncStringSerializer`, `AsyncLongDeserializer`, and so on.
- You pass the serializers to `Create`, or set the `key.serializer` / `value.serializer` config key, as in Java. With neither, `Create` throws Java's `ConfigException`.
- A deserializer is not called for a null key or value: the record's field is `null`.
- `ReadOnlyMemoryDeserializer` hands out a `ReadOnlyMemory<byte>` over the consumer's own bytes, which you may keep. A `ReadOnlyMemorySerializer` sends it again without a copy.

The `Send` callback is Java's `Callback`: `ICallback.OnCompletion(metadata, exception)`. The `CommitAsync` callback is Java's `OffsetCommitCallback`: `IOffsetCommitCallback.OnComplete(offsets, exception)`. The rebalance listener is Java's `ConsumerRebalanceListener`: `IConsumerRebalanceListener`.

### Configuration

A client takes its configuration as one `IReadOnlyDictionary<string, object?>`, with the Java client's keys, values and defaults. The [Java client's configuration reference](https://kafka.apache.org/documentation/#configuration) applies, apart from the differences listed below.

```csharp
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Producer;

var configs = new Dictionary<string, object?>
{
    [ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = "localhost:9092",
    [ProducerConfig.LINGER_MS_CONFIG] = 5,
    [ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG] = true,
};
using var producer = KafkaProducer<string, string>.Create(configs, new StringSerializer(), new StringSerializer());
```

- The key constants are on `ProducerConfig`, `ConsumerConfig` and `AdminClientConfig`, as in Java. `TopicConfig`, `SaslConfigs`, `SslConfigs` and the other config-name classes are in `Confluent.Kafka.Common.Config`.
- A value can be a C# value of the type Java accepts for the key (`bool`, `int`, `long`, `double`, `string`, or an `IList` for a list key) or the string Java would parse. A value of the wrong type, or one the client refuses, throws `ConfigException` with Java's message from `Create`.
- A combination of values that the client cannot build a producer or consumer from throws `KafkaException("Failed to construct kafka producer")` (or `consumer`), with the `ConfigException` as its `InnerException`, as in Java. For example, a `delivery.timeout.ms` lower than `linger.ms` plus `request.timeout.ms`. Catch both when you check a configuration.
- Config keys keep Java's units. `linger.ms` is an `int` in milliseconds, but method timeouts are `TimeSpan`s (`Poll(TimeSpan.FromMilliseconds(100))`).
- As in Java, the client logs its config values at INFO when it is built, with passwords shown as `[hidden]`, then one INFO line naming the keys it did not use. A key the client does not know is accepted, and only shows up in that line.
- No config value is a callback apart from the serializer functions below, and no `Create` takes an error callback or a logger. A failed operation throws, or fails its future.

#### Differences from Java

| Topic | Java | .NET |
|---|---|---|
| Form | `Properties` or `Map<String, Object>` | one `IReadOnlyDictionary<string, object?>`, named `configs` (`conf` for the admin client, as in Java). Merge a defaults chain yourself |
| `CommonClientConfigs` | holds the shared keys | not in the .NET client: it is not public API in Kafka 4.4. Use `ProducerConfig.BOOTSTRAP_SERVERS_CONFIG` and so on |
| A `null` value | the key holds `null` | `null` means "not set", so the default applies. A key whose validator rejects `null` throws `ConfigException`, as in Java |
| `key.serializer`, `value.deserializer`, … | a Java class | a function that returns the serializer: a `Func<ISerializer<T>>`, or a `Func<IAsyncSerializer<T>>` on an async client. The client calls it once, then calls `Configure(configs, isKey)` on a serializer that implements `ISerializerWithConfigure<T>`, as Java configures a serializer it builds |
| Partitioner | `partitioner.class`; keys hashed with murmur2 | `partitioner.type`: `ConsistentRandomPartitioner` (the default, a CRC-32 hash as in librdkafka), `Murmur2RandomPartitioner` (Java's hash) or `RoundRobinPartitioner`. Set `Murmur2RandomPartitioner` to send each key to the same partition as a Java producer. `partitioner.class` has no effect |
| `group.protocol` | optional: `classic` (the default) or `consumer` | mandatory, and must be `consumer` (KIP-848). `classic` is not available. A consumer without `group.protocol=consumer` throws `UnsupportedOperationException` |
| SASL | `GSSAPI` (the default), `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER` | only `PLAIN`, with the user and password in `sasl.jaas.config` (`PlainLoginModule`). Any other mechanism is rejected, so set `sasl.mechanism=PLAIN` |
| SSL key and trust stores | `JKS` (the default), `PKCS12` or `PEM` | only `PEM`, which is the default. Encrypted private keys are not supported. `ssl.key.password`, `ssl.keystore.password` and `ssl.truststore.password` have no effect |
| Default trust store | the JVM's `cacerts` | the operating system's certificate verifier. On Linux, a host without a CA bundle sets a truststore key or the `SSL_CERT_FILE` environment variable |
| JVM-only SSL keys | `ssl.provider`, `ssl.keymanager.algorithm`, `ssl.trustmanager.algorithm`, `ssl.secure.random.implementation` | checked as in Java, but have no effect |
| Keys whose value is a class | `interceptor.classes`, `metric.reporters`, `partition.assignment.strategy`, `ssl.engine.factory.class`, the `sasl.*.class` keys | not supported: accepted, but only listed as unused |
| Other keys with no effect | `config.providers`, `security.providers`, `enable.metrics.push` | not supported: accepted, but only listed as unused |
| Logging | SLF4J, set up by the application | the Rust core logs to stderr, filtered by the `RUST_LOG` environment variable, which shows errors only by default. Set `RUST_LOG=info` to see the config values and the unused keys. The .NET layer writes the few events it cannot throw, such as an exception a `Send` callback throws, to `System.Diagnostics.Trace` |

### Nullable annotations and generics

- The package is annotated for nullable reference types, so the compiler warns about a `null` where Java rejects one, and about a value you read without checking for `null` where Java may return one (`TKey? Key()`, `int? Partition()`).
- The clients and the records are generic in the key and value types: `KafkaConsumer<TKey, TValue>`, `ConsumerRecord<TKey, TValue>`. You write the type arguments on `Create`, as you write them in Java: `KafkaConsumer<string, string>.Create(…)`.
- On .NET 10 the library is trimming and Native AOT compatible.

### Compared with the Rust client

Both clients follow Java, but each language expresses some things differently:

| Topic | Rust | .NET |
|---|---|---|
| Overloads | one method per overload: `commit_sync_with_offsets_timeout(..)` | Java's overloads: `Commit(offsets, timeout)` |
| `commitSync` / `commitAsync` | `commit_sync` / `commit_async` | `Commit` / `CommitAsync` |
| Methods that block in Java | `async` | a sync class, and an async peer where they return a `Task` |
| Building a client | `KafkaProducer::new(ProducerConfig::new(&props)?, ..)` | `KafkaProducer<TKey, TValue>.Create(configs, ..)` |
| Errors | one flat `Error` enum with predicates (`is_retriable_error()`) | one class per Java exception (`catch (RetriableException)`) |
| `null` | `Option` | `null`, with nullable annotations |
| Getter and setter with one Java name | `timeout_ms()` / `set_timeout_ms(..)` | two overloads, `TimeoutMs()` / `TimeoutMs(5000)` |
| Admin options | `create_topics_with_options(..)` | `CreateTopics(newTopics, options)` |
| Calling the consumer from a listener | through a `ConsumerHandle` | through the consumer itself |

## Examples

Each example shows the same operation in the Java API and its .NET translation.

### Producer example - send a record and block for its acknowledgement

#### Java

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
Producer<String, String> producer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer());
producer.send(new ProducerRecord<>("my-topic", "key", "value")).get();
producer.close();
```

#### .NET

```csharp
var props = new Dictionary<string, object?> { ["bootstrap.servers"] = "localhost:9092" };
IProducer<string, string> producer =
    KafkaProducer<string, string>.Create(props, new StringSerializer(), new StringSerializer());
producer.Send(new ProducerRecord<string, string>("my-topic", "key", "value")).Get();
producer.Close();
```

#### With a using block

Java's `try`-with-resources becomes a `using` block. Leaving the block disposes the producer, which closes it as `Close()` does: it waits for the records sent before it, also when an exception leaves the block. Unlike `Close()`, `Dispose()` does not throw a close failure.

```java
try (Producer<String, String> producer =
         new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {
    producer.send(new ProducerRecord<>("my-topic", "key", "value")).get();
}
```

```csharp
using (IProducer<string, string> producer =
           KafkaProducer<string, string>.Create(props, new StringSerializer(), new StringSerializer()))
{
    producer.Send(new ProducerRecord<string, string>("my-topic", "key", "value")).Get();
}
```

Every client is `IDisposable` (`using var consumer = KafkaConsumer<…>.Create(…)`, `using IAdmin admin = Admin.Create(…)`), so the other examples can be written the same way.

With the async producer, awaiting `Send` waits for metadata or buffer space and returns the record's future, and awaiting `Get()` waits for the broker. Leaving the `await using` block closes the producer without blocking a thread:

```csharp
await using (var producer = await AsyncKafkaProducer<string, string>.Create(
                 props, new AsyncStringSerializer(), new AsyncStringSerializer()))
{
    AsyncKafkaFuture<RecordMetadata> future =
        await producer.Send(new ProducerRecord<string, string>("my-topic", "key", "value"));
    await future.Get();
}
```

### Consumer example - subscribe to topics and poll a batch of records in a loop

Java's `subscribe(Collection<String>)` is `Subscribe(IReadOnlyCollection<string>)`, so an array or a list of topics can be passed directly.

#### Java

```java
KafkaConsumer<byte[], byte[]> consumer =
    new KafkaConsumer<>(props, new ByteArrayDeserializer(), new ByteArrayDeserializer());
consumer.subscribe(Arrays.asList("foo", "bar"));
while (true) {
    ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<byte[], byte[]> record : records)
        System.out.printf("offset = %d%n", record.offset());
}
```

#### .NET

```csharp
KafkaConsumer<byte[], byte[]> consumer =
    KafkaConsumer<byte[], byte[]>.Create(props, new ByteArrayDeserializer(), new ByteArrayDeserializer());
consumer.Subscribe(new[] { "foo", "bar" });
while (true)
{
    ConsumerRecords<byte[], byte[]> records = consumer.Poll(TimeSpan.FromMilliseconds(100));
    foreach (ConsumerRecord<byte[], byte[]> record in records)
        Console.WriteLine($"offset = {record.Offset()}");
}
```

### Consumer example - with a rebalance listener

Subscribe with a rebalance listener that commits the offsets before partitions are revoked, then poll a batch. In Java and in .NET, this is a `ConsumerRebalanceListener` passed to `Subscribe`. C# has no anonymous classes, so the listener is a class that implements `IConsumerRebalanceListener`, and the parameter keeps the name of Java's interface declaration, `callback`.

The listener runs on the thread that calls `Poll()`, inside `Poll()`, as in Java. So, as in Java, it can keep a reference to the consumer and call it.

#### Java

```java
consumer.subscribe(Arrays.asList("foo", "bar"), new ConsumerRebalanceListener() {
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        consumer.commitSync(); // flush offsets before the partitions move
    }
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        System.out.println("assigned: " + partitions);
    }
});
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records)
        System.out.printf("offset = %d, value = %s%n", record.offset(), record.value());
}
```

#### .NET

```csharp
sealed class CommittingRebalanceListener(IConsumer<string, string> consumer) : IConsumerRebalanceListener
{
    public void OnPartitionsRevoked(IReadOnlyCollection<TopicPartition> partitions) =>
        consumer.Commit(); // flush offsets before the partitions move

    public void OnPartitionsAssigned(IReadOnlyCollection<TopicPartition> partitions) =>
        Console.WriteLine($"assigned: [{string.Join(", ", partitions)}]");
}

consumer.Subscribe(new[] { "foo", "bar" }, new CommittingRebalanceListener(consumer));
while (true)
{
    ConsumerRecords<string, string> records = consumer.Poll(TimeSpan.FromMilliseconds(100));
    foreach (ConsumerRecord<string, string> record in records)
        Console.WriteLine($"offset = {record.Offset()}, value = {record.Value()}");
}
```

### AdminClient - Create a topic and block until the request completes or fails.

Java declares each admin operation as a pair: `createTopics(newTopics)` and `createTopics(newTopics, options)`. In .NET these are two overloads of `CreateTopics`.

#### Java

```java
CreateTopicsResult result = admin.createTopics(
    Set.of(new NewTopic("my-topic", 12, (short) 3)));
result.values().get("my-topic").get(); // block until created or failed
```

#### .NET

```csharp
CreateTopicsResult result = admin.CreateTopics(
    new[] { new NewTopic("my-topic", 12, (short)3) });
result.Values()["my-topic"].Get(); // block until created or failed
```

When you need to override the default options, pass them to the second overload:

```csharp
CreateTopicsResult result = admin.CreateTopics(
    new[] { new NewTopic("my-topic", 12, (short)3) },
    new CreateTopicsOptions().ValidateOnly(true));
result.All().Get(); // block until created or failed
```

## Interface Details

In the listings below, each line is one Java overload. The doc comments are left out.

### Producer interface

The equivalent of the Java `Producer<K, V>` interface is the interface `IProducer<TKey, TValue>`. Applications use `KafkaProducer<TKey, TValue>`, and tests use `MockProducer<TKey, TValue>`, just like in Java.

```csharp
public interface IProducer<TKey, TValue> : IDisposable
{
    void InitTransactions();
    void BeginTransaction();
    void SendOffsetsToTransaction(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        IConsumerGroupMetadata groupMetadata);
    void CommitTransaction();
    void AbortTransaction();
    KafkaFuture<RecordMetadata> Send(ProducerRecord<TKey, TValue> record);
    KafkaFuture<RecordMetadata> Send(ProducerRecord<TKey, TValue> record, ICallback? callback);
    void Flush();
    IReadOnlyList<PartitionInfo> PartitionsFor(string topic);
    IReadOnlyDictionary<MetricName, IMetric> Metrics();
    void Close();
    void Close(TimeSpan timeout);
}
```

On `IAsyncProducer<TKey, TValue>` (which is also `IAsyncDisposable`) every method except `Metrics()` returns a `Task`, and `Send` returns a `ValueTask<AsyncKafkaFuture<RecordMetadata>>`, which is awaited twice: `await (await producer.Send(record)).Get()`. `Send` has a third overload, which takes an `IAsyncCallback`.

- `Send` returns once the producer has the record. It waits up to `max.block.ms` for metadata or for buffer space, as Java's does.
- `Close()` waits for the callbacks of the records sent before it. `Close(timeout)` waits at most `timeout`, then fails what is left.
- A `Send` that returned belongs to the `Flush()`, `CommitTransaction()` or `AbortTransaction()` after it.
- Java's `clientInstanceId`, `registerMetricForSubscription` and `unregisterMetricFromSubscription` are not in the .NET client: the C API has no entry point for them.

The application uses `KafkaProducer<TKey, TValue>`, built by `Create`. Java's `(Map)` and `(Properties)` constructors are both the `(configs)` overload, which takes the serializers from the configuration. A serializer argument that is `null` also comes from the configuration:

```csharp
public sealed class KafkaProducer<TKey, TValue> : IProducer<TKey, TValue>
{
    public static KafkaProducer<TKey, TValue> Create(IReadOnlyDictionary<string, object?> configs);
    public static KafkaProducer<TKey, TValue> Create(
        IReadOnlyDictionary<string, object?> configs,
        ISerializer<TKey>? keySerializer,
        ISerializer<TValue>? valueSerializer);
}
```

The `ProducerRecord` looks like this:

```csharp
public sealed class ProducerRecord<TKey, TValue>
{
    public ProducerRecord(string topic, int? partition, long? timestamp, TKey? key, TValue? value,
                          IEnumerable<IHeader>? headers);
    public ProducerRecord(string topic, int? partition, long? timestamp, TKey? key, TValue? value);
    public ProducerRecord(string topic, int? partition, TKey? key, TValue? value,
                          IEnumerable<IHeader>? headers);
    public ProducerRecord(string topic, int? partition, TKey? key, TValue? value);
    public ProducerRecord(string topic, TKey? key, TValue? value);
    public ProducerRecord(string topic, TValue? value);
    public string Topic();
    public int? Partition();
    public long? Timestamp();
    public TKey? Key();
    public TValue? Value();
    public IHeaders Headers();
}
```

The delivery callback is Java's `Callback`. On failure `exception` is set, and every field of `metadata` but the topic and the partition is `-1`:

```csharp
public interface ICallback
{
    void OnCompletion(RecordMetadata metadata, Exception? exception);
}
```

### Consumer interface

The equivalent of the Java `Consumer<K, V>` interface is the interface `IConsumer<TKey, TValue>`. Applications use `KafkaConsumer<TKey, TValue>`, and tests use `MockConsumer<TKey, TValue>`, just like in Java.

Only the KIP-848 consumer group rebalance protocol is supported, so `group.protocol` is mandatory and must be `consumer`. The `classic` protocol is not available. A consumer without `group.protocol=consumer` throws `UnsupportedOperationException`.

The methods that stay synchronous on both consumers are in `IConsumerCommon`, which `IConsumer` and `IAsyncConsumer` extend:

```csharp
public interface IConsumerCommon
{
    void Wakeup();
    IConsumerGroupMetadata GroupMetadata();
    IReadOnlyCollection<TopicPartition> Assignment();
    IReadOnlyCollection<string> Subscription();
    IReadOnlyCollection<TopicPartition> Paused();
    void EnforceRebalance();
    void EnforceRebalance(string? reason);
    IReadOnlyDictionary<MetricName, IMetric> Metrics();
}

public interface IConsumer<TKey, TValue> : IConsumerCommon, IDisposable
{
    ConsumerRecords<TKey, TValue> Poll(TimeSpan timeout);
    void Subscribe(IReadOnlyCollection<string> topics);
    void Subscribe(IReadOnlyCollection<string> topics, IConsumerRebalanceListener callback);
    void Subscribe(SubscriptionPattern pattern);
    void Subscribe(SubscriptionPattern pattern, IConsumerRebalanceListener callback);
    void Unsubscribe();
    void Assign(IReadOnlyCollection<TopicPartition> partitions);
    void Pause(IReadOnlyCollection<TopicPartition> partitions);
    void Resume(IReadOnlyCollection<TopicPartition> partitions);
    void SeekToBeginning(IReadOnlyCollection<TopicPartition> partitions);
    void SeekToEnd(IReadOnlyCollection<TopicPartition> partitions);
    long Position(TopicPartition partition);
    long Position(TopicPartition partition, TimeSpan timeout);
    void Commit();
    void Commit(TimeSpan timeout);
    void Commit(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets);
    void Commit(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets, TimeSpan timeout);
    void CommitAsync();
    void CommitAsync(IOffsetCommitCallback callback);
    void CommitAsync(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
                     IOffsetCommitCallback? callback);
    void Seek(TopicPartition partition, long offset);
    void Seek(TopicPartition partition, OffsetAndMetadata offsetAndMetadata);
    long? CurrentLag(TopicPartition topicPartition);
    IReadOnlyDictionary<TopicPartition, OffsetAndMetadata?> Committed(
        IReadOnlyCollection<TopicPartition> partitions);
    IReadOnlyDictionary<TopicPartition, OffsetAndMetadata?> Committed(
        IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout);
    IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?> OffsetsForTimes(
        IReadOnlyDictionary<TopicPartition, long> timestampsToSearch);
    IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?> OffsetsForTimes(
        IReadOnlyDictionary<TopicPartition, long> timestampsToSearch, TimeSpan timeout);
    IReadOnlyDictionary<TopicPartition, long> BeginningOffsets(IReadOnlyCollection<TopicPartition> partitions);
    IReadOnlyDictionary<TopicPartition, long> BeginningOffsets(
        IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout);
    IReadOnlyDictionary<TopicPartition, long> EndOffsets(IReadOnlyCollection<TopicPartition> partitions);
    IReadOnlyDictionary<TopicPartition, long> EndOffsets(
        IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout);
    IReadOnlyList<PartitionInfo> PartitionsFor(string topic);
    IReadOnlyList<PartitionInfo> PartitionsFor(string topic, TimeSpan timeout);
    IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>> ListTopics();
    IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>> ListTopics(TimeSpan timeout);
    void Close();
    void Close(CloseOptions option);
}
```

On `IAsyncConsumer<TKey, TValue>` (which is also `IAsyncDisposable`) every method of `IConsumer` returns a `Task`, and `Subscribe` and `CommitAsync` have more overloads, which take an `IAsyncConsumerRebalanceListener` or an `IAsyncOffsetCommitCallback`. The `Task` of `CommitAsync` completes once the core has accepted the commit; the callback receives the broker's answer.

- `Poll()` runs the deserializers on the caller's thread. If the first record of the batch fails, `Poll()` throws `RecordDeserializationException`, with the deserializer's exception as its `InnerException`. If a later record fails, `Poll()` returns the records before it, and the next `Poll()` throws for the failing record. Either way the partitions are sought back to their first record not returned, so `Seek(e.TopicPartition(), e.Offset() + 1)` skips the failing record.
- `Wakeup()`, from any thread, makes the waiting call throw `WakeupException`.
- Pattern subscription takes a `SubscriptionPattern`, which the broker matches (RE2/J). Java's overloads that take a `java.util.regex.Pattern` match on the client and are not translated.
- `EnforceRebalance` only logs that it is not supported, as Java's does under KIP-848.
- Java's `clientInstanceId`, `registerMetricForSubscription` and `unregisterMetricFromSubscription`, and the share consumer (KIP-932), are not in the .NET client: the C API has no entry point for them.

The application uses `KafkaConsumer<TKey, TValue>`, built by `Create`. A deserializer argument that is `null` comes from the configuration:

```csharp
public sealed class KafkaConsumer<TKey, TValue> : IConsumer<TKey, TValue>
{
    public static KafkaConsumer<TKey, TValue> Create(IReadOnlyDictionary<string, object?> configs);
    public static KafkaConsumer<TKey, TValue> Create(
        IReadOnlyDictionary<string, object?> configs,
        IDeserializer<TKey>? keyDeserializer,
        IDeserializer<TValue>? valueDeserializer);
}
```

The `ConsumerRecord` looks like this:

```csharp
public sealed class ConsumerRecord<TKey, TValue>
{
    public const long NO_TIMESTAMP = -1;
    public const int NULL_SIZE = -1;
    public ConsumerRecord(string topic, int partition, long offset, TKey? key, TValue? value);
    // ... and Java's two longer constructors, with the timestamp, sizes, headers,
    // leader epoch and delivery count.
    public string Topic();
    public int Partition();
    public long Offset();
    public long Timestamp();
    public TimestampType TimestampType();
    public TKey? Key();
    public TValue? Value();
    public IHeaders Headers();
    public int? LeaderEpoch();
    public short? DeliveryCount();
    public int SerializedKeySize();
    public int SerializedValueSize();
}
```

And `ConsumerRecords`, which `Poll()` returns, looks like this:

```csharp
public sealed class ConsumerRecords<TKey, TValue> : IReadOnlyCollection<ConsumerRecord<TKey, TValue>>
{
    public static readonly ConsumerRecords<TKey, TValue> EMPTY;
    // Java's deprecated ConsumerRecords(Map) constructor is not translated.
    public ConsumerRecords(
        IReadOnlyDictionary<TopicPartition, IReadOnlyList<ConsumerRecord<TKey, TValue>>> records,
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> nextOffsets);
    public IReadOnlyList<ConsumerRecord<TKey, TValue>> Records(TopicPartition partition);
    public IEnumerable<ConsumerRecord<TKey, TValue>> Records(string topic);
    public IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> NextOffsets();
    public IReadOnlyCollection<TopicPartition> Partitions();
    public IEnumerator<ConsumerRecord<TKey, TValue>> GetEnumerator();
    public int Count();
    public bool IsEmpty();
    public static ConsumerRecords<TKey, TValue> Empty();
}
```

The rebalance listener is an interface. Java's `default` method `onPartitionsLost` is an extension method that calls `OnPartitionsRevoked`, unless the listener implements `IConsumerRebalanceListenerWithPartitionsLost`:

```csharp
public interface IConsumerRebalanceListener
{
    void OnPartitionsRevoked(IReadOnlyCollection<TopicPartition> partitions);
    void OnPartitionsAssigned(IReadOnlyCollection<TopicPartition> partitions);
}

public interface IConsumerRebalanceListenerWithPartitionsLost : IConsumerRebalanceListener
{
    void OnPartitionsLost(IReadOnlyCollection<TopicPartition> partitions);
}
```

### Admin interface

The equivalent of the Java `Admin` interface is the interface `IAdmin`. Applications get a `KafkaAdminClient` from `Admin.Create`, as in Java (or `IAdmin.Create` in C# 14), and tests use `MockAdminClient`. Every operation follows the same shape as `CreateTopics`:

```csharp
public interface IAdmin : IDisposable
{
    CreateTopicsResult CreateTopics(IReadOnlyCollection<NewTopic> newTopics);
    CreateTopicsResult CreateTopics(IReadOnlyCollection<NewTopic> newTopics, CreateTopicsOptions options);
    // ... every other operation the same way ...
    void Close(TimeSpan timeout);
    void Close();
}

public static class Admin
{
    public static IAdmin Create(IReadOnlyDictionary<string, object?> conf);
}
```

- Each operation returns its `*Result` at once. The result holds one `KafkaFuture` per key (for example one per topic), or one for the whole operation. `All()` gives one future for every key.
- `AsyncAdmin.Create` returns an `IAsyncAdmin`, an `AsyncKafkaAdminClient`. Its operations return at once too, and their results are classes of their own, named `Async` + the Java name (`AsyncCreateTopicsResult`), which hold `AsyncKafkaFuture`s. Its `Close` returns a `Task`.
- The sync client completes its futures on one background thread, as Java's admin thread does.
- Java's `metrics()`, `clientInstanceId` and the metric subscriptions, and the operations for share groups, streams groups, Raft voters, the metadata quorum and `unregisterBroker`, are not in the .NET client: the C API has no entry point for them.

## Changes from the librdkafka-based client

The .NET client is the next major version of `Confluent.Kafka`, and its API is the Java client's. So code written for the librdkafka-based client needs changes. The [Client APIs](README.md#migration) RFC describes the migration guides and tooling. The main changes are:

| librdkafka-based client | This client |
|---|---|
| `new ProducerBuilder<TKey, TValue>(config).Build()`, `ConsumerBuilder`, `AdminClientBuilder` | `KafkaProducer<TKey, TValue>.Create(configs, …)`, `KafkaConsumer<TKey, TValue>.Create(configs, …)`, `Admin.Create(conf)` |
| typed config classes (`new ProducerConfig { BootstrapServers = … }`) with librdkafka keys, e.g. `message.max.bytes` | a dictionary of Java config keys, e.g. `max.request.size`; `ProducerConfig` holds the key names |
| every type in the `Confluent.Kafka` namespace | one namespace per Java package (`Confluent.Kafka.Producer`, `Confluent.Kafka.Common.Errors`, …) |
| properties (`tp.Topic`, `result.Message.Value`) | Java's methods (`tp.Topic()`, `record.Value()`) |
| `await producer.ProduceAsync(topic, new Message<TKey, TValue> { Key = …, Value = … })` returns a `DeliveryResult` | `await (await producer.Send(new ProducerRecord<TKey, TValue>(topic, key, value))).Get()` returns a `RecordMetadata` |
| `producer.Produce(topic, message, deliveryHandler)` with an `Action<DeliveryReport<TKey, TValue>>` | `producer.Send(record, callback)` with an `ICallback`, run on the producer's completion thread; there is no producer `Poll()` |
| `consumer.Consume(…)` returns one `ConsumeResult` or `null` | `consumer.Poll(timeout)` returns a `ConsumerRecords` batch |
| `SetPartitionsAssignedHandler(…)` and `SetPartitionsRevokedHandler(…)` on the builder | `Subscribe(topics, listener)`, with an `IConsumerRebalanceListener` |
| `ISerializer<T>.Serialize(T data, SerializationContext context)` returns a `byte[]` | `ISerializer<T>.Serialize(string topic, T? data)` returns a `ReadOnlyMemory<byte>?`; the async clients take `IAsyncSerializer<T>` |
| `KafkaException` holding an `Error` with `Code` and `IsFatal`; `ProduceException`, `ConsumeException` | one exception class per Java exception (`catch (RetriableException)`); `KafkaException` is the base class |
| `adminClient.CreateTopicsAsync(specs)` returns a `Task`, and throws `CreateTopicsException` | `admin.CreateTopics(newTopics)` returns a `CreateTopicsResult` of `KafkaFuture`s; a failure throws `ExecutionException` |
| `Confluent.SchemaRegistry.Serdes` | built on the librdkafka-based client, so it does not work with this one yet |

## More comprehensive examples

These are complete, runnable examples, which you can also find in the [`dotnet/examples`](../../dotnet/examples) directory.

### Producer example

This producer reads lines from stdin and sends each one to a topic. A delivery callback prints where each record landed.

```csharp
using System;
using System.Collections.Generic;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Producer;

if (args.Length != 2)
{
    Console.Error.WriteLine("Usage: Producer <bootstrap-brokers> <topic>");
    return 1;
}

string broker = args[0];
string topic = args[1];

// Producer configuration.
// The keys are the Java client's: https://kafka.apache.org/documentation/#producerconfigs
Dictionary<string, object?> conf = new() { ["bootstrap.servers"] = broker };

// Create the producer. The serializers encode keys and values as UTF-8; the records sent here have no key.
KafkaProducer<string, string> producer = KafkaProducer<string, string>.Create(conf, new StringSerializer(), new StringSerializer());

try
{
    // Read lines from stdin and send each one (without its newline).
    // Send() does not throw when the local buffer is full: it waits for space, up to max.block.ms.
    string? line;
    while ((line = Console.In.ReadLine()) is not null)
    {
        ProducerRecord<string, string> record = new(topic, line.TrimEnd());
        producer.Send(record, new DeliveryCallback(record));
    }

    // Wait until every message has been delivered or has failed.
    Console.Error.WriteLine("% Waiting for outstanding deliveries");
    producer.Flush();
}
finally
{
    producer.Close();
}

return 0;

/// <summary>
/// Per-message delivery callback, run on the producer's background completion thread once the message is
/// delivered or has permanently failed (after retries). It holds its record, since the metadata carries no value.
/// </summary>
internal sealed class DeliveryCallback(ProducerRecord<string, string> record) : ICallback
{
    public void OnCompletion(RecordMetadata metadata, Exception? exception)
    {
        if (exception is not null)
        {
            Console.Error.WriteLine($"% Message failed delivery: {record.Value()}: {exception.Message}");
        }
        else
        {
            Console.Error.WriteLine(
                $"% Message delivered to {metadata.Topic()} [{metadata.Partition()}] @ {metadata.Offset()}: {record.Value()}");
        }
    }
}
```

### Consumer example

This consumer subscribes to topics, prints every record it reads, and prints every change to its assignment. A Ctrl+C wakes it up, and `Close()` commits the final offsets and leaves the group.

```csharp
using System;
using System.Collections.Generic;
using System.Linq;
using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Errors;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Consumer;

if (args.Length < 3)
{
    Console.Error.WriteLine("Usage: Consumer <bootstrap-brokers> <group> <topic1> <topic2> ..");
    return 1;
}

string broker = args[0];
string group = args[1];
string[] topics = args[2..];

// Consumer configuration.
// The keys are the Java client's: https://kafka.apache.org/documentation/#consumerconfigs
Dictionary<string, object?> conf = new()
{
    ["bootstrap.servers"] = broker,
    ["group.id"] = group,
    // This client speaks only the KIP-848 consumer group protocol.
    ["group.protocol"] = "consumer",
    ["auto.offset.reset"] = "earliest",
    // With auto-commit (the default), the consumer commits the offsets of the records Poll() returned every
    // auto.commit.interval.ms (5 s), before a rebalance takes partitions away, and on Close(). Processing
    // each batch before the next Poll() gives at-least-once delivery.
};

// Create the consumer. The deserializers decode keys and values as UTF-8.
KafkaConsumer<string, string> consumer = KafkaConsumer<string, string>.Create(conf, new StringDeserializer(), new StringDeserializer());

// Ctrl+C wakes the consumer up: the Poll() in progress, or the next one, throws WakeupException.
// Cancelling the event keeps the process running, so that Close() runs.
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    consumer.Wakeup();
};

// Read messages from Kafka, print to stdout.
try
{
    // Subscribe to the topics. Inside the try, so that a failed Subscribe() still closes the consumer.
    consumer.Subscribe(topics, new PrintRebalance(consumer));

    while (true)
    {
        // Poll() returns a batch of records, possibly empty. A failed Poll() throws a KafkaException.
        ConsumerRecords<string, string> records = consumer.Poll(TimeSpan.FromSeconds(1));
        foreach (ConsumerRecord<string, string> record in records)
        {
            Console.Error.WriteLine(
                $"% {record.Topic()} [{record.Partition()}] at offset {record.Offset()} with key {record.Key() ?? "null"}:");
            Console.WriteLine(record.Value());
        }
    }
}
catch (WakeupException)
{
    Console.Error.WriteLine("% Aborted by user");
}
finally
{
    // Close the consumer: it commits the final offsets and leaves the group.
    consumer.Close();
}

return 0;

/// <summary>
/// Prints each change to the consumer's assignment. The methods run on the thread calling Poll(), and the
/// rebalance waits for them to return.
/// </summary>
internal sealed class PrintRebalance(IConsumer<string, string> consumer) : IConsumerRebalanceListenerWithPartitionsLost
{
    public void OnPartitionsAssigned(IReadOnlyCollection<TopicPartition> partitions)
    {
        // A listener may call back into its consumer.
        Console.Error.WriteLine(
            $"% Assigned: {PartitionList(partitions)}; assignment now: {PartitionList(consumer.Assignment())}");
    }

    public void OnPartitionsRevoked(IReadOnlyCollection<TopicPartition> partitions)
    {
        Console.Error.WriteLine($"% Revoked: {PartitionList(partitions)}");
    }

    public void OnPartitionsLost(IReadOnlyCollection<TopicPartition> partitions)
    {
        Console.Error.WriteLine($"% Lost: {PartitionList(partitions)}");
    }

    private static string PartitionList(IEnumerable<TopicPartition> partitions)
    {
        string list = string.Join(
            ", ", partitions.OrderBy(p => p.Topic(), StringComparer.Ordinal).ThenBy(p => p.Partition()));
        return list.Length == 0 ? "(none)" : list;
    }
}
```

### Async consumer example

The same consumer on `AsyncKafkaConsumer`. A Ctrl+C cancels the token given to `Poll`. The listener's methods return tasks, which the consumer awaits while `Poll` runs. Leaving the `await using` block closes the consumer.

```csharp
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Consumer;

if (args.Length < 3)
{
    Console.Error.WriteLine("Usage: AsyncConsumer <bootstrap-brokers> <group> <topic1> <topic2> ..");
    return 1;
}

string broker = args[0];
string group = args[1];
string[] topics = args[2..];

// Consumer configuration.
// The keys are the Java client's: https://kafka.apache.org/documentation/#consumerconfigs
Dictionary<string, object?> conf = new()
{
    ["bootstrap.servers"] = broker,
    ["group.id"] = group,
    // This client speaks only the KIP-848 consumer group protocol.
    ["group.protocol"] = "consumer",
    ["auto.offset.reset"] = "earliest",
    // With auto-commit (the default), the consumer commits the offsets of the records Poll() returned every
    // auto.commit.interval.ms (5 s), before a rebalance takes partitions away, and on Close(). Processing
    // each batch before the next Poll() gives at-least-once delivery.
};

// Ctrl+C cancels the token given to Poll(): the poll ends, and its task throws OperationCanceledException.
// Cancelling the event keeps the process running, so that the consumer is closed.
CancellationTokenSource cancellation = new();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cancellation.Cancel();
};

// The deserializers decode keys and values as UTF-8.
await using (AsyncKafkaConsumer<string, string> consumer = await AsyncKafkaConsumer<string, string>.Create(conf, new AsyncStringDeserializer(), new AsyncStringDeserializer()))
{
    await consumer.Subscribe(topics, new PrintRebalance(consumer));

    // Read messages from Kafka, print to stdout.
    try
    {
        while (true)
        {
            // Poll() returns a batch of records, possibly empty. A failed Poll() throws a KafkaException.
            ConsumerRecords<string, string> records = await consumer.Poll(TimeSpan.FromSeconds(1), cancellation.Token);
            foreach (ConsumerRecord<string, string> record in records)
            {
                Console.Error.WriteLine(
                    $"% {record.Topic()} [{record.Partition()}] at offset {record.Offset()} with key {record.Key() ?? "null"}:");
                Console.WriteLine(record.Value());
            }
        }
    }
    catch (OperationCanceledException)
    {
        Console.Error.WriteLine("% Aborted by user");
    }
}
// Leaving the block closed the consumer: it committed the final offsets and left the group.

return 0;

/// <summary>
/// Prints each change to the consumer's assignment. On the async consumer the methods return tasks: they run on
/// the consumer's own thread while Poll() runs, and the rebalance waits for their tasks to end.
/// </summary>
internal sealed class PrintRebalance(IAsyncConsumer<string, string> consumer)
    : IAsyncConsumerRebalanceListenerWithPartitionsLost
{
    public async Task OnPartitionsAssigned(IReadOnlyCollection<TopicPartition> partitions)
    {
        // A listener may call back into its consumer.
        await Console.Error.WriteLineAsync(
            $"% Assigned: {PartitionList(partitions)}; assignment now: {PartitionList(consumer.Assignment())}");
    }

    public async Task OnPartitionsRevoked(IReadOnlyCollection<TopicPartition> partitions)
    {
        await Console.Error.WriteLineAsync($"% Revoked: {PartitionList(partitions)}");
    }

    public async Task OnPartitionsLost(IReadOnlyCollection<TopicPartition> partitions)
    {
        await Console.Error.WriteLineAsync($"% Lost: {PartitionList(partitions)}");
    }

    private static string PartitionList(IEnumerable<TopicPartition> partitions)
    {
        string list = string.Join(
            ", ", partitions.OrderBy(p => p.Topic(), StringComparer.Ordinal).ThenBy(p => p.Partition()));
        return list.Length == 0 ? "(none)" : list;
    }
}
```

### Admin example

This admin client creates a topic, waits for the result of each topic, then lists the topics. A topic that already exists is reported, not thrown. Leaving the `using` block closes the client.

```csharp
using System;
using System.Collections.Generic;
using System.Linq;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Errors;

if (args.Length != 2)
{
    Console.Error.WriteLine("Usage: AdminClient <bootstrap-brokers> <topic>");
    return 1;
}

string broker = args[0];
string topic = args[1];

// Admin configuration.
// The keys are the Java client's: https://kafka.apache.org/documentation/#adminclientconfigs
Dictionary<string, object?> conf = new() { ["bootstrap.servers"] = broker };

using (IAdmin admin = Admin.Create(conf))
{
    // CreateTopics() returns its result at once; the result holds one KafkaFuture per topic.
    CreateTopicsResult result = admin.CreateTopics([new NewTopic(topic, 3, (short)1)]);

    // Get() waits for a topic and throws ExecutionException for a failed one, the error being its
    // InnerException.
    foreach ((string name, KafkaFuture future) in result.Values())
    {
        try
        {
            future.Get();
            Console.WriteLine($"Topic {name} created");
        }
        catch (ExecutionException e) when (e.InnerException is TopicExistsException)
        {
            Console.WriteLine($"Topic {name} already exists");
        }
    }

    // ListTopics() returns one future with every topic's name.
    IEnumerable<string> names = admin.ListTopics().Names().Get().OrderBy(n => n, StringComparer.Ordinal);
    Console.WriteLine($"Topics: [{string.Join(", ", names)}]");
}

return 0;
```
