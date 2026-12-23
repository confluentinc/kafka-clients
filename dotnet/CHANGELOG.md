# Changelog

All notable changes to the `Confluent.Kafka` .NET package are documented in this file.

Before GA the public API is not stable, and an interface may change even in a minor release.

## [Unreleased]

### Changed

- `sasl.jaas.config` is parsed as the Java client parses it: a value Java
  rejects (a module line with no terminating `;`, no control flag, a login
  module this client does not have, an unquoted value
  that starts with `/` or `-` or is a number, an empty value) fails the
  client's `Create` with Java's message, in the `InnerException` chain of its
  `KafkaException`, such as "JAAS config entry not terminated by semi-colon".
  Two of Java's messages quote a token of the value, which can be part of a
  password; they print `[hidden]` in its place: "Invalid login module control
  flag '[hidden]' in JAAS config" and "Value not specified for key '[hidden]'
  in JAAS config". "No LoginModule found for <name>" prints `[hidden]` for a
  name that is not written as a class name (letters, digits, `.`, `_`, `$`),
  which only a quoted first token can be.
- `sasl.jaas.config` names the PLAIN login module by Java's class name,
  `org.apache.kafka.common.security.plain.PlainLoginModule`, so a value
  written for Java's clients works unchanged. Earlier releases did not read
  the name; a value that names another module now fails the client's
  `Create` with "No LoginModule found for <name>".
- A failure while a client builds its network client (a TLS store that
  cannot be loaded, a `sasl.jaas.config` error) is now the `InnerException`
  of a `KafkaException` "Failed to create new NetworkClient", which is the
  `InnerException` of the `KafkaException` from the client's `Create`, as in
  the Java client. In earlier releases the failure was that exception's
  direct `InnerException`.
- New configuration keys `sasl.username` and `sasl.password`, as in
  librdkafka: the credentials of SASL/PLAIN, in place of `sasl.jaas.config`,
  which stays for compatibility with Java's clients. Set both: one without
  the other fails the client's `Create` with "sasl.username and sasl.password
  must be set", as in librdkafka. Set one form: either key next to
  `sasl.jaas.config` fails the client's `Create` with "sasl.username and
  sasl.password cannot be set together with sasl.jaas.config". Both values
  are trimmed, as every configuration value is, and the client's
  configuration log prints `[hidden]` for both. The mechanism is named
  by Java's `sasl.mechanism` or by librdkafka's `sasl.mechanisms`, which is
  read as `sasl.mechanism`. Both may be set when they name the same
  mechanism; otherwise the configuration fails with "sasl.mechanism and
  sasl.mechanisms cannot name different mechanisms".
- Under a SASL security protocol, a client built with neither
  `sasl.jaas.config` nor `sasl.username` and `sasl.password` fails its
  `Create` with Java's "Could not find a 'KafkaClient' entry …"
  message.
- A PLAIN login module without a `username` or a `password` no longer fails
  `Create`. As in Java, the client is built and each connection fails. The
  core names the cause in its "Error connecting to node …" line, which it
  prints on stderr when `RUST_LOG` enables it (`RUST_LOG=warn`), not through
  `System.Diagnostics.Trace`. With `RUST_LOG` unset, nothing names the cause.
- Clients with the same SASL settings share one login. The core prints
  "Successfully logged in." once per new login, on stderr under
  `RUST_LOG=info`.

## [4.4.0-beta.1] - 2026-11-30

First preview release of the 4.4.0 .NET client, built on the Confluent Kafka
Rust client, which the package ships as a native library. Its API is the Apache
Kafka Java client's (4.4.0), in C# form.

> **Preview:** not yet recommended for production use. The public API is not
> stable before the GA release and may change. We welcome your feedback while
> the design is still open.

### Clients

- Producer, consumer and admin client, each as a blocking class
  (`KafkaProducer`, `KafkaConsumer`, `KafkaAdminClient`) and an async peer
  (`AsyncKafkaProducer`, `AsyncKafkaConsumer`, `AsyncKafkaAdminClient`).
- Mock clients for tests (`MockProducer`, `MockConsumer`, `MockAdminClient`),
  each with an async peer.
- The producers and consumers are built by their static `Create`, the admin
  clients by `Admin.Create` / `AsyncAdmin.Create`.

### Producer

- Send with a callback and a future for the record's metadata; flush and close.
  The async `Send` is awaited twice, once for the hand-over and once for the
  delivery: `await (await producer.Send(record)).Get()`.
- Idempotent producer and transactions.

### Consumer

- KIP-848 consumer group protocol: subscribe to topics or to a broker-side
  pattern, or assign partitions manually.
- Rebalance listeners, which can commit, seek and query the consumer from
  inside the callback.
- Offset commits (waiting and not waiting), seek and offset lookups, pause and
  resume, and `Wakeup()`.
- Zero-copy reads: `ReadOnlyMemoryDeserializer` hands out the consumer's own
  bytes, which a `ReadOnlyMemorySerializer` produces again without a copy.

### Admin client

- Topics and partitions, configurations, consumer groups and offsets, ACLs,
  quotas, SCRAM credentials, delegation tokens, transactions, features and log
  directories. Each operation returns its result at once, with one future per
  key, as in Java.

### Common

- Java's API in C# form: Java's names in PascalCase, getters as methods, Java's
  overloads, and each type in the namespace of its Java package
  (`Confluent.Kafka.Producer`, `Confluent.Kafka.Common.Serialization`).
- Typed errors, one class per Java exception, caught by class
  (`catch (RetriableException)`).
- One future type, `KafkaFuture` / `AsyncKafkaFuture`, for every future the
  clients hand out.
- Built-in serializers and deserializers (strings, byte arrays,
  `ReadOnlyMemory<byte>?`, booleans, integers, floating point, `Guid`), with
  async forms for the async clients; a serializer can also come from the
  configuration.
- Configuration with the Java client's keys, as a dictionary of typed values.
- Without a truststore, the broker certificate is verified by the operating
  system's certificate verifier. On Linux, a host without a CA bundle must set
  a truststore key or `SSL_CERT_FILE`.
- Builds for .NET 10, .NET Framework 4.6.2 and .NET Standard 2.0, with Native
  AOT on .NET 10. Native libraries for Linux x64 and arm64 (glibc 2.28 or
  later), macOS arm64, and Windows x64 and x86.
- Each client (`KafkaProducer`, `KafkaConsumer`, `KafkaAdminClient` and their
  async peers) writes a preview warning when it is created: to
  `System.Diagnostics.Trace`, and to standard error when the application has
  added no trace listener of its own. The `Confluent.Kafka.DisablePreviewWarning`
  switch turns it off. The mock clients write none.

### Known limitations

- Not compatible with the API of the librdkafka-based Confluent.Kafka 2.x. The
  two share the package id, so a project gets one of them for its whole
  dependency graph, and packages built on 2.x, such as
  Confluent.SchemaRegistry.Serdes, do not work with this version.
- Only the KIP-848 consumer group protocol: set `group.protocol=consumer`.
  `classic`, Java's default, is rejected.
- The share consumer (KIP-932) is not included.
- Limited pluggable interfaces: no custom partitioners, interceptors or metric
  reporters.
- Of the SASL mechanisms, only `PLAIN` is supported. Keys and certificates must
  be PEM (no JKS or PKCS12).
- KIP-714 client telemetry (`clientInstanceId` and the metric subscriptions)
  is not offered, and the producer's metrics lack Java's network metrics.
- macOS x64 (Intel), Windows arm64 and musl-based Linux (Alpine) are not
  supported yet. .NET 8 and 9 run on the .NET Standard 2.0 build, but are not
  supported.
