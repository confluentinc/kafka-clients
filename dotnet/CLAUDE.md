# Confluent Kafka .NET Binding — Claude Rules

**What this is.** The rulebook for the .NET binding under `bindings/dotnet/` — a
P/Invoke wrapper that restores Apache Kafka's **Java client API shape** in
idiomatic C# on top of the Rust core's C ABI. It holds the .NET binding's
*shape, decisions, and governance*; the boundary *mechanics* live in
`.claude/rules/ffi-marshalling.md`.

**How it loads.** Working anywhere under `bindings/dotnet/` stacks three
rulebooks: root `CLAUDE.md` → `dotnet/.claude/rules/bindings.md` → this file. Heavy deep-dives
live in `.claude/rules/*.md`. `ffi-marshalling.md` loads when you read an interop
file it lists; otherwise read them **on demand** — this rulebook links them explicitly.
In those rule files, a bare `CLAUDE.md §N` means this file when it has §N (§1–§8),
and `rust/CLAUDE.md` otherwise.
The shared cross-binding rulebook (moved from `bindings/CLAUDE.md` in M17/P2) is [`dotnet/.claude/rules/bindings.md`](.claude/rules/bindings.md) — read it explicitly.

**The one law:** the binding restores the Java **shape** in C# **idiom** and holds **no Kafka
logic** — batching, partitioning, retries, offsets all live once, in the Rust
core. So it's **not a 1:1 mirror** — expect host-only types with no Java/C-ABI
counterpart: `NativeMethods`, `SafeHandle` subclasses, `IDisposable`, marshalling
helpers, the C-callback→delegate adapter, the `TaskCompletionSource` bridge.
That's expected scaffolding — plumbing for the shape + safe resource management,
never Kafka behavior. If you're writing Kafka behavior in C#, you're in the wrong
layer.

---

## 1 · Orientation

**Four layers.** Java client (the shape) → Rust core (`src/…`, all logic) → C ABI
(`src/ffi/*.rs` → generated `target/include/confluent_kafka_bindings.h`) → **.NET binding**
(a `NativeMethods` P/Invoke class + `SafeHandle`s + managed types).

**One call, end to end** (mechanics → ffi-marshalling.md):

```
producer.Send(record)  ──►  ValueTask<AsyncKafkaFuture<RecordMetadata>>   (await → handed over · await future.Get() → delivered)
   validate args · serialize · seal headers · pin key/value · build the record (OptionsBuilder) · Callback_new (self = the record's state)
        │  P/Invoke: kafka_producer_Producer_send_with_callback_cb(view, record, callback, cb, opaque)
        │  the handover cb unpins; the first stage completes in Send when the producer takes or refuses
        │    the record at once, else in the cb on the CompletionThread. Later on_completion runs the user
        │    callback, then the record's future (its AsyncKafkaFutureImpl) completes, on the CompletionThread
        │    (ffi §A1, §A6, §A7). The consumer and admin use the same queue.
        ▼
   C ABI  kafka_producer_Producer_send_with_callback_cb / _Producer__execute_callbacks   (flat pointers, out_err)
        ▼
   Rust   Producer::send(ProducerRecord, Callback) → KafkaFuture<RecordMetadata>   (the logic)
```

**Status:** The C ABI exposes the **producer**, **consumer** and **admin client**. Every blocking op
has a blocking form and a `_cb` twin, whose completion is queued for the client's
`__execute_callbacks` (M19/P1; the `851c8d95` ABI, ledger 65), except that the
producer's `send_cb` and `send_with_callback_cb` complete inside the call when the producer takes
or refuses the record at once (`ffi-marshalling.md` §A1); the consumer's instantaneous ops have no `_cb` twin
(`assignment`/`subscription`/`paused`/`group_metadata`/`metrics`/`wakeup`). There is no
`client_id`, and the consumer has no `ClientId()` (ledger 102). `enforce_rebalance` has a `_cb`
twin, but `EnforceRebalance` stays sync: Java's KIP-848 `enforceRebalance` only logs.
`current_lag` and `seek_*` wait on the background task and have `_cb` twins, so `CurrentLag`
and `Seek` are blocking members on `IConsumer` and return a `Task` on `IAsyncConsumer`
(decision 22, ledger 103). Java's `close(CloseOptions)` is `Close(CloseOptions)`, over
`close_with_options` and its `_cb` twin (decision 22). ⚠ `Consumer_commit_async` is Java's
`commitAsync`: a call with `out_err` that returns once the commit is started; its `_cb` twin
`commit_async_cb` completes when the core has accepted the commit (decision 13). The `_cb` twin
of `commitSync` is `commit_sync_cb`. The nine timed forms (`*_with_timeout` and
`commit_sync_with_offsets_timeout`), each with a `_cb` twin, carry Java's `Duration` overloads
(decision 22). The admin client is exposed
as `IAdmin` (`KafkaAdminClient` / `MockAdminClient`, M15); since M15/P14 that is
the sync flavour, beside the async `IAsyncAdmin` (`AsyncKafkaAdminClient` /
`AsyncMockAdminClient`). Every admin RPC returns its `*Result_t` at once, its futures complete
through `kafka_common_KafkaFuture_get_cb`, and only `close` and `close_with_timeout` have `_cb`
twins (M19/P1). Producer transactions are exposed on all four producer classes (§4 **Producer
transactions**). Source of truth for the surface = `src/ffi/*.rs` +
`cbindgen.toml` (the header is generated, not checked in).

---

## 2 · Project layout

**Intended file map** — the idiomatic dotnet/runtime layout: top-level `src/`
and `tests/` siblings under `bindings/dotnet/`, one folder per project (the
shared solution + build config stay at the `bindings/dotnet/` root). The library
project is split by visibility so the public *shape* is auditable at a glance and
the unsafe boundary is quarantined:

```
bindings/dotnet/
├─ Confluent.Kafka.sln    ← solution + shared config at the root
├─ Directory.Build.props · .editorconfig · .gitignore
├─ src/
│  └─ Confluent.Kafka/    ← the library project (named for the package id, §4)
│     ├─ Producer/ · Consumer/ · Admin/   ← public API: one folder per Java package, `clients` dropped
│     ├─ Common/  + Acl/ · Config/ · Errors/ · Header/ · Header/Internals/ · Quota/ · Record/ ·
│     │            Resource/ · Security/Auth/ · Security/Token/Delegation/ · Serialization/
│     └─ Internal/                       ← internal scaffolding — the ONLY non-public folder
│        └─ Interop/                      ← P/Invoke boundary — unsafe lives only here
└─ tests/
   ├─ Confluent.Kafka.UnitTests/          ← Mock* unit tests
   └─ Confluent.Kafka.IntegrationTests/   ← broker-backed tests (the Kafka test server), as python/test/integration
```

(Folders are organizational; C# accessibility is still the `internal` keyword +
the assembly.) **`Internal/` is the visibility marker — the *only* folder that
implies non-public:** every type under it is explicitly `internal` (and `sealed`
where practical), and `Internal/Interop/` is the only place `unsafe` appears.
Wanting a type under `Internal/` to be `public` is the signal it belongs in the public tree.
`Common/Header/Internals/` is Java's package `common.header.internals`: its two classes, `RecordHeader` and
`RecordHeaders`, are `internal`, as Java's package is not public API, and sit beside the public interfaces they
implement, as `Metric` sits beside `IMetric` (ledger 608, §3 Java names).
**Every public type lives in the namespace of its Java package, and its file in the folder that
mirrors that namespace** (M20/P1, ledger 253): drop `org.apache.kafka.`, then `clients.`, PascalCase
each remaining segment, and prefix `Confluent.Kafka.`, as the Rust core names its modules (root
`CLAUDE.md` §2). So `org.apache.kafka.clients.producer.KafkaProducer` is
`Confluent.Kafka.Producer.KafkaProducer` in `Producer/KafkaProducer.cs`,
`org.apache.kafka.common.acl.AclBinding` is `Confluent.Kafka.Common.Acl.AclBinding` in
`Common/Acl/AclBinding.cs`, and `org.apache.kafka.common.security.token.delegation.DelegationToken`
is `Confluent.Kafka.Common.Security.Token.Delegation.DelegationToken`. The only public types declared in
`Confluent.Kafka` itself are the eight JDK exception classes (below). IDE0130 (`.editorconfig`) makes a namespace that does not match its folder
a build error, and `PublicNamespaceLayoutTests` checks every exported type against its Java
package, read from `kafka/`. There is no inner `src/` inside the project: the outer top-level
`src/` *is* the library project's parent.

- **A Java package the binding does not have yet** gets its own namespace and folder when its first
  public type arrives (`org.apache.kafka.common.metrics` → `Common/Metrics/`), never the nearest
  existing one, as Python does.
- **One file per Java top-level class**, named after the C# type, with the class's Java nested types
  nested in it. A C# type that only completes a Java class sits in that class's file: the
  non-generic `KafkaFuture` (Java's `KafkaFuture<Void>`) beside `KafkaFuture<T>`, a static class
  holding a Java enum's methods beside the enum (`<Enum>Methods`, §3 Java names rule 9), and the
  `<Interface>Extensions` class and
  `I<Interface>With<Method>` interfaces beside the interface whose Java default methods they carry (§3
  Java names rule 10). A Java nested type leaves its outer class only where C# cannot keep Java's name
  inside it (CS0102: a member of the outer type has that name), and then sits beside it, in the same
  namespace: `GroupMembershipOperation` (Java `CloseOptions.GroupMembershipOperation`, ledger 109),
  `ConfigResourceType` (Java `ConfigResource.Type`, M15/P3 D16), `OpType` (Java
  `AlterConfigOp.OpType`), `UpgradeType` (Java `FeatureUpdate.UpgradeType`, beside Java's
  `upgradeType()` method, ledger 368).
- **A .NET-only public type** lives in the namespace and folder of the Java-backed type it pairs
  with: an async peer with its sync type (`AsyncKafkaProducer`, `IAsyncProducer` and
  `IAsyncCallback` in `Producer/`; every `Async*Result`, `AsyncKafkaAdminClient`,
  `AsyncMockAdminClient` and `IAsyncAdmin` in `Admin/`; `AsyncKafkaFuture` in `Common/`), the types
  carrying Java's default methods with their interface (§3 Java names rule 10:
  `ConsumerRebalanceListenerExtensions` and `IConsumerRebalanceListenerWithPartitionsLost` beside
  `IConsumerRebalanceListener`, `Admin` beside `IAdmin`), the
  shared consumer surface with `IConsumer` (`IConsumerCommon`), and a C#-only enum with the type that takes
  it (`ClientQuotaMatchType` with `ClientQuotaFilterComponent` in `Common/Quota/`). *(Python keeps an
  async class in its sync class's module.)*
- **Errors** follow the same rule. Each Java exception class the C enum `kafka_common_Error_e`
  names, and each of Java's abstract bases above them, becomes a class of the same name with
  Java's parent, generated by `rust/xtask/src/error_hierarchy.rs` as Python's are
  (`KafkaException` and `RecordDeserializationException` stay hand-written), in the namespace of
  its Java package: `common.errors` → `Confluent.Kafka.Common.Errors`
  (`SerializationException`, `RecordDeserializationException`), `common` → `Confluent.Kafka.Common`
  (`KafkaException`, `InvalidRecordException`), `clients.consumer` → `Confluent.Kafka.Consumer`
  (`CommitFailedException`), `clients.producer` → `Confluent.Kafka.Producer`
  (`BufferExhaustedException`), `common.config` → `Confluent.Kafka.Common.Config`
  (`ConfigException`), `common.requests` → `Confluent.Kafka.Common.Requests`
  (`CorrelationIdMismatchException`). Two Java classes of one name stay apart in their two
  namespaces, as Java's do: `Confluent.Kafka.Consumer.OffsetOutOfRangeException` and
  `Confluent.Kafka.Common.Errors.OffsetOutOfRangeException`, and likewise `InvalidOffsetException`;
  code that needs both qualifies one. The Java built-in exceptions get Java-named classes too (§3,
  the `KafkaException` hierarchy row), in the root `Confluent.Kafka` namespace, as Python keeps
  them at `confluent_kafka`: each one's package (`java.lang`, `java.util`, `java.util.concurrent`)
  maps to the root itself. Each derives from the .NET built-in that stands in for Java's chain:

  | JDK class | .NET parent |
  |---|---|
  | `IllegalArgumentException` | `ArgumentException` |
  | `IllegalStateException` | `InvalidOperationException` |
  | `IndexOutOfBoundsException` | `ArgumentOutOfRangeException` |
  | `UnsupportedOperationException` | `NotSupportedException` |
  | `ConcurrentModificationException` | `InvalidOperationException` |
  | `NoSuchElementException` | `InvalidOperationException` |
  | `ExecutionException` | `Exception` |
  | `TimeoutException` | `System.TimeoutException` |

  Inside any `Confluent.Kafka.*` namespace a simple name finds a type of the enclosing
  `Confluent.Kafka` before any `using`, so a bare `TimeoutException` there silently means the root
  class, never `System`'s (in `Confluent.Kafka.Common.Errors` it means Kafka's own). Library code
  therefore names every `TimeoutException` in full: `Confluent.Kafka.TimeoutException`,
  `Common.Errors.TimeoutException` or `global::System.TimeoutException`;
  `TimeoutExceptionNameTests` fails on a bare one in `src/Confluent.Kafka`. User code outside
  `Confluent.Kafka` that imports both `System` and `Confluent.Kafka` gets CS0104 for
  `TimeoutException`, and qualifies or aliases it
  (`using FutureTimeoutException = Confluent.Kafka.TimeoutException;`,
  `using KafkaTimeoutException = Confluent.Kafka.Common.Errors.TimeoutException;`).
- **Names that are also namespaces.** A type may share its name with a namespace segment, as a Java
  class and a package can. Inside any `Confluent.Kafka.Common.*` namespace the simple name of a
  segment under `Common` (`Config`, `Record`, `Header`) means that namespace (CS0118), whatever the
  `using` lines say, so a type of that name is written qualified there: the admin client's `Config`
  as `Admin.Config`. No type under `Common` has such a name (Java's `Header` is `IHeader`, ledger
  596); a later one follows the same rule. CA1724 stays at its default, off.
- **`using` lines.** A file imports each namespace it uses with one `using` line outside its
  namespace (IDE0065), in `dotnet format`'s order; there is no `global using`. Code in a
  `Confluent.Kafka.*` namespace (the tests, the gRPC server, soak, perf) imports them like user code
  does; only the eight JDK exception classes are reachable through the enclosing `Confluent.Kafka`
  namespace (above).

- **public folders** (`src/Confluent.Kafka/Producer/`, `Consumer/`, `Admin/`, `Common/` and its
  subfolders) — **all public API**, whatever the C# kind: the client types *and* the supporting
  value types, enums, interfaces and exceptions, each in its Java package's folder and namespace
  (above). If a user can name it, it lives here.
- `Internal/` — **internal** managed scaffolding
  (`Confluent.Kafka.Internal`): the completion bridge (`CompletionThread`, one drain
  thread per client that has one, ffi §0.3; the future engines `KafkaFutureImpl` (sync) and
  `AsyncKafkaFutureImpl` (async), which share `FutureState<T>`; `Completion`; the
  `_cb` → `TaskCompletionSource` adapters, ffi §A7/§B7), the client configuration's type check and
  text (§4 **Config**).
- `Internal/Interop/` — the **P/Invoke boundary**
  (`Confluent.Kafka.Internal.Interop`): the `NativeMethods`
  `[DllImport]` class (`NativeMethods.cs` — the name CA1060 requires),
  `SafeHandle`s, `Utf8Marshal` helpers, callback delegates, and the blittable
  `[StructLayout]` structs the ABI passes by value (`KafkaBytes`, the ABI's `kafka_Bytes_t`); a
  record (`ProducerRecord_t`) is an opaque handle, not mirrored. `unsafe` lives only here; 1:1
  with `ffi-marshalling.md`.
- `tests/Confluent.Kafka.UnitTests/` — `Mock*` unit tests
  (`MockProducer`; `MockConsumer` as the consumer lands), a top-level sibling of
  `src/` in its own project directory **outside** the library tree — so default
  SDK compile globbing never pulls test files into the library assembly (no
  compile-scoping hack needed); `InternalsVisibleTo` grants access to internals.
- `tests/Confluent.Kafka.UnitTests.NetStandard/` — the same unit tests (it compiles
  `Confluent.Kafka.UnitTests`' files), run on net10.0 against the library's **netstandard2.0**
  build through `SetTargetFramework`: the build a .NET 8 application loads (ledgers 648, 649). It
  defines `CONFLUENT_KAFKA_NETSTANDARD2_0` for the tests whose library behaviour differs between the
  builds (ledger 652), and is in the solution, so every `dotnet test -f net10.0` of it runs both.
- `tests/Confluent.Kafka.IntegrationTests/` — the binding's broker-backed tests, as Python's
  `test/integration`: a cluster of the Kafka test server (`tools/kafka-test-server`) from the perf
  suite's `KafkaBrokerFixture.cs` (linked, not referenced), net10.0, in the solution. They need a
  JDK and the built server (`make test-server`), and fail without them. `Grpc.Net.Client` and
  `Google.Protobuf`, which call the server, are test-only packages here and in the perf suite,
  never in `src/` or `Confluent.Kafka.UnitTests`.

---

## 3 · The target: the .NET API shape

Read [design/api-shape.md](design/api-shape.md) before changing the binding's public API or the behaviour of a public call, even when no signature changes; `dotnet/CLAUDE.md §3 rule N` citations refer to the rules there.

---

## 4 · Design decisions

Defaults + rationale; the implementing agent takes the default unless the feature
argues otherwise, and records any deviation in the phase PLAN or COMMENTS.DONE, and,
where it is needed, in one concise code comment (§4 Comments).

| Decision | Default | Why / when |
|---|---|---|
| **Namespace / package id** | **`Confluent.Kafka`** — the assembly and package id (same identity as ckd, which this client is meant to replace), and the root of the namespaces: each public type is in its Java package's namespace below it (§2), none in `Confluent.Kafka` itself. ⚠ **Strong gate — revisit before publishing:** a shared id means a project can hold ckd 2.x **or** this client, never both, so ckd's Schema-Registry / OAuthBearer packages can't be mixed in. Decide then: own SR integration, or diverge the id. | before any public type |
| **Target frameworks** | `net462`, `netstandard2.0` and `net10.0` (ledger 648): Microsoft-supported runtimes only, so no `net8.0` build, as .NET 8 left Microsoft support on 2026-11-10. A .NET 8 or 9 application gets the `netstandard2.0` build, which runs there, Native AOT included, but is not a supported setup (README, Platforms). Every test and tool project targets `net10.0` (the unit tests also `net462`) and CI installs no .NET 8 runtime; `tests/Confluent.Kafka.UnitTests.NetStandard` and AotSmoke's `-p:ConfluentKafkaNetStandard=true` publish test the `netstandard2.0` build on .NET 10 (ledger 649), and the package smoke test (`tools/PackageSmoke`, `.semaphore/test-nupkg.sh` / `.ps1`) runs a `net8.0` build, rolled forward to .NET 10, against the package's own `netstandard2.0` asset and the dependencies its nuspec lists (PR #365 review). The `netstandard2.0` build refuses a `Half`, `Int128` or `UInt128` config value, which the `net10.0` build takes: .NET Standard 2.0 has no such types (ledger 652). | a .NET release entering or leaving Microsoft support |
| **Disposal** | Both `IAsyncDisposable.DisposeAsync()` (primary; closes, joins the client's drain thread and destroys on the closing thread, §4 **Close/Dispose**, without blocking a thread) and `IDisposable.Dispose()` (blocking fallback). `close(Duration)` → `Close(TimeSpan)` where Java keeps it (no `Async` suffix — mirrors Java). The consumer's `close(Duration)` is deprecated in Java and not translated: the consumer has `Close()` and `Close(CloseOptions)` over `close_with_options[_cb]` (decision 22). The producer has it (M19/P1, ledger 82): `void Close(TimeSpan)` on `IProducer` and `Task Close(TimeSpan, CancellationToken)` on `IAsyncProducer`, over `kafka_producer_Producer_close_with_timeout_cb`. The timeout bounds the drain of the queued sends and the close; the delivery reports are then awaited without a bound, as Java's `close(Duration)` joins its I/O thread. A negative timeout throws `IllegalArgumentException` with Java's message, "The timeout cannot be negative.", on `KafkaProducer` and `AsyncKafkaProducer`, before the closed check, as in Java; the mocks close as for zero, as Java's mock never reads the timeout. `TimeSpan.Zero` is valid. Admin (M15/P14): `IAsyncAdmin : IAsyncDisposable, IDisposable` follows this default; the sync `IAdmin : IDisposable` only (as `IProducer` / `IConsumer`), with a blocking `void Close()` and `void Close(TimeSpan)`. `IAsyncAdmin` has `Task Close(CancellationToken)` and `Task Close(TimeSpan, CancellationToken)` (ledger 175). `Close()` and `Dispose` call `kafka_admin_Admin_close_cb`, and `Close(TimeSpan)` calls `kafka_admin_Admin_close_with_timeout_cb`. The sync flavour waits on a `Completion` (decision 4a), as Python's sync admin does. The async flavour completes its `Task` from the `cb`, and its token ends only the caller's wait. A negative timeout throws `IllegalArgumentException` with Java's message before the closed check (ledgers 82, 174). The mocks' `Close` does nothing and reads no timeout, as Java's mock (decision 21, ledger 174); `Dispose` still frees the native mock. | first client type |
| **Cancellation** | `CancellationToken` on every async method, honored best-effort. CKRDA0016 checks that each public one in `src/` ends with `CancellationToken cancellationToken = default`, except a callback the client calls (`On…`), the futures (`KafkaFuture`, `AsyncKafkaFuture`) and a member that implements or overrides a `System` one (`DisposeAsync`). **Producer:** the `Send` token never cancels the record. Already cancelled at the call: `Send` throws `OperationCanceledException` and nothing is sent. If it fires while a queued record waits, the first stage (the `ValueTask` that hands back the future) still waits for the hand-over, up to `max.block.ms`, then ends with `OperationCanceledException` carrying the token, whatever the outcome, as Python's `send` does. A record the producer took is still sent, and its delivery callback fires once; a record `Close` fails runs none. After the hand-over, and for a record taken or refused inside the call, the token does nothing. `Get(token)` ends only that wait, and `Cancel(bool)` on a send's future returns `false` (Java's `FutureRecordMetadata`). CKD's token cancels the one Task it returns. **Consumer:** maps to `wakeup()` → the in-flight op cancels/faults (ffi §B7). A host-idiom addition Java lacks (allowed by `dotnet/.claude/rules/bindings.md §2`). | first async method |
| **Sync vs async** | Decide **per method from the Java implementation** (`AsyncKafkaConsumer` / `KafkaProducer`) — never from the Javadoc, the interface, or the method name. Three triggers make it async; everything else stays sync. See the **Sync vs async** note below. | every public method |
| **Async naming** | Method names **mirror Java** — **no** `Async` suffix (`Send`, `Poll`, `Commit`). The sync/async distinction is carried by the **interface/class**, not the method name (`IAsyncProducer`/`IAsyncConsumer` async; `IProducer`/`IConsumer` the deferred sync mirror), matching `dotnet/.claude/rules/bindings.md §2.2` + the Python sibling. `Task`-returning methods still return `Task`; the name just drops the suffix. | first async method |
| **Interface naming** | Async interfaces `IAsyncProducer` / `IAsyncConsumer`; the sync mirror is `IProducer` / `IConsumer` — **`IConsumer` is shipped (M5/P8a)**, `IProducer` still deferred. C#'s `I`-prefix is the lexical marker for an interface (Framework Design Guidelines; analyzer CA1715 warns without it); the sync/async split is carried by the **interface + type** (`IAsyncConsumer`/`AsyncKafkaConsumer` async, `IConsumer`/`KafkaConsumer` sync), **no `Async` suffix on methods** (they mirror Java). Each has a real + mock impl (`KafkaProducer`/`MockProducer`, `AsyncKafkaConsumer`/`AsyncMockConsumer`, `KafkaConsumer`/`MockConsumer`). Deviation: strict-Java bare `Producer`/`Consumer` (fights CA1715 / dev expectation). | first interface type |
| **Key/value type** | `ReadOnlyMemory<byte>` both ways. **Producer (send):** zero-copy — pins the user buffer via `MemoryHandle` (ffi §A4). **Consumer (receive):** wraps an owned copied array (copy-out, §6.4), not a pin; a memory-form deserializer gets a view that keeps the batch alive (keep-alive, §6.4). `byte[]`-only is an acceptable interim. | porting `ProducerRecord` / `ConsumerRecord` |
| **Serializers** | **Foundation shipped (M6/P1a)** — the bidirectional serde surface `ISerializer<T>` (`ReadOnlyMemory<byte>? Serialize(topic, T)`, M23/P1) + `IDeserializer<T>` (`T Deserialize(topic, ReadOnlySpan<byte>)`, sync + zero-copy over the batch, ffi §B4) + `ISerde<T>` (Java's pair: `Serializer()` / `Deserializer()`, returned new by each `Serdes` member; `WrapperSerde`, `SerdeFrom`), with the built-in `Serdes` (`String()`, `ByteArray()`, `Integer()`, `Long()`, `Double()`, `UUID()`, `Void()`, Java's names — Java wire-format parity) and `SerializationException`. `IDeserializer<T>` is **now consumed by the shipped typed consumers (M6/P1b)** — the zero-copy typed poll deserializes each record's key/value from a `ReadOnlySpan<byte>` over the native batch (no intermediate per-record `byte[]`), applying the **null→`default(T)` three-state** model (absent → `default(T)`, deserializer NOT called; present-empty → 0-length span; present → the span). The headers forms and `Configure` follow §3 Java names rule 10; the client calls the headers forms. It calls `Configure` only on a serde it built from the configuration (**From the configuration**, below), never on one it was given, as Java never configures a given instance. The typed poll applies a **mandatory `SerializationException` wrap** of any deserializer throw (a `RecordDeserializationException : SerializationException` with Java's fields and accessors, carrying the inner exception: decisions 11 and 22. `Poll` returns the records before the bad one and throws only when there are none, after seeking the failing partition back to the bad record and later partitions to their first record not returned, decision 11. The deserialize runs on the caller's thread, or in the async `Poll`'s continuation, never on the drain thread or inside a native callback). `ISerializer<T>` is **now consumed by the shipped typed producer (M11/P5)** — `Send` serializes each record's key/value to bytes **above** the bytes-based native producer (before the P/Invoke), always invoking the serializer even on a `null` `TKey`/`TValue` (Java-faithful — the `ReadOnlyMemory<byte>?` return drives the absent/present-empty/present sentinel, the intentional inverse of the consumer's not-invoked short-circuit), and handling a serializer's throw as Java's `doSend` on `KafkaProducer` / `AsyncKafkaProducer` (§3; the mocks pass every serializer exception on unchanged, as Java's `MockProducer`): an `InvalidCastException` is wrapped in a **`SerializationException` thrown synchronously** for the sync `Send` and for an async `Send` with two built-in serializers (serialize is pre-native on the caller thread), an `ApiException` goes to the callback and a failed future, and any other exception is rethrown unchanged; an async `Send` that awaits a serializer ends its first stage with these exceptions instead (§3). No serializer callback through the ABI (`CLAUDE.md §11`); the per-record `Callback_t` is the delivery callback, not a serde (ffi §A6). See §3 for the sketch + the deliberate deviations. **From the configuration** (M23/P8, ledgers 553–581): each constructor of the four real clients is a static `Create` with the constructor's parameters, and the class has no public constructor: `Create(configs)` and `Create(configs, keySerializer, valueSerializer)` (`Map`; there is no `Properties` form, §4 **Config**). `KafkaProducer.Create` and `KafkaConsumer.Create` return the client; `AsyncKafkaProducer.Create` and `AsyncKafkaConsumer.Create` return a `Task` of it and take a last optional `CancellationToken` *(deviation from Java's constructors, ledger 573. Why: a C# constructor cannot await, and an asynchronous serde's `Configure` may wait; the synchronous clients have the same shape so that the four are built alike)*. As in Java, a serializer argument that is null is built from the configuration: under `key.serializer` / `value.serializer` (consumer: `key.deserializer` / `value.deserializer`) the configuration holds a **function that returns the serde**, a `Func<ISerializer<TKey>>` on `KafkaProducer`, a `Func<IAsyncSerializer<TKey>>` on `AsyncKafkaProducer`, and the deserializer interfaces on the consumers; a delegate returning a class that implements the interface is accepted, as `Func<out T>` is covariant. Nothing is built by reflection: a string, a `System.Type` or a function of another interface is a bare `ConfigException` "Expected value to be a System.Func<…>, but it was a …". The order is Java's: a null argument whose key is missing or null (the key, then the value) is Java's "Invalid value null for configuration key.serializer: must be non-null."; then the binding's type checks and the core's validation of the configuration, all bare; then, as inside Java's constructor `try`, the key function runs and the client calls `Configure(configs, true)` on the instance if it implements the `…WithConfigure<T>` interface, then the value with `false`, and the core builds the client. On an asynchronous client `Configure` returns a `ValueTask` and is awaited with `Create`'s token; the checks before the first function throw from the call, and what follows fails the task (ledger 581). `configs` is a copy of the user's configuration *(deviation: without the `client.id` the core resolves, which Java adds. Goes when: the C ABI returns it, ledger 561)*. A function that returns null or throws, a `Configure` that throws, or a `SerdeGuard` refusal of a built instance is a `KafkaException` "Failed to construct kafka producer" / "… consumer" with the cause as `InnerException`; a cancelled `Create` is a bare `OperationCanceledException` (ledger 576). A serde given as an argument is never configured. The mocks keep their public constructors, have no `Create` and read no function, as Java's mocks have no configuration route. Each other setting Java fills by reflection (`partitioner.class`, `interceptor.classes`, `metric.reporters`, `config.providers`, the SASL and OAuth handler classes, `ssl.engine.factory.class`) gets, when it is translated, a setter on `ProducerConfig` / `ConsumerConfig` that takes an object the user built, as the Rust core's `ProducerConfig::set_partitioner` does. *(Deviation from Java: a function where Java takes a class or a class name. Why: without reflection, trimming and native AOT stay open, and the user's function can pass constructor arguments.)* **Disposal** (M22/P2): the four real clients dispose each serializer or deserializer they were given, or built from the configuration, once, key then value, after the destroy (§4 **Close/Dispose**, step 6): a synchronous client one that is `IDisposable`, an asynchronous client one that is `IAsyncDisposable`, and only through that interface (ledger 575). An asynchronous client refuses, at `Create`, a serde that is `IDisposable` without being `IAsyncDisposable` ("<Type> implements IDisposable but does not implement IAsyncDisposable, so the producer would never dispose it."). They are also disposed when the core fails to build the client with Java's wrapped "Failed to construct kafka producer" / "… consumer", not, for a given one, for an error it returns bare, such as a configuration value it cannot parse, which Java raises before its constructor's `try` (ledger 447). When the value serde cannot be built from the configuration (its function throws or returns null, the client refuses the instance, or its `Configure` throws), a producer also disposes a key serializer it was given, as Java's constructor holds it by then and closes it; a consumer leaves a given key deserializer to its owner, as Java's consumer holds neither deserializer yet (ledger 562). A serde the client built is disposed on every failure of `Create` after its function returned it, the bare `group.protocol=classic` refusal and a cancellation included, since the user holds no reference to it (ledgers 562, 564, 576); a throwing `Dispose` is written to one `Trace.TraceWarning` and never rethrown, as Python logs and never raises. The mocks never dispose them, as Java's and Python's mocks. | ✅ M6/P1a (foundation) · ✅ M6/P1b (typed consumers) · ✅ M11/P5 (typed producer) · ✅ M22/P2 (disposal); M23/P8 (`Create`, serdes from the configuration) |
| **Config** | One `IReadOnlyDictionary<string, object?> configs` on each `Kafka*` client's `Create`: Java's `Map<String, Object>`, with no `Properties` form, as Python merges it. Keys are **Java dotted names** (`bootstrap.servers` required). A value is a C# value of a type Java's `ConfigDef.parseType` accepts for the key's type (`bool`; `int` for INT, `short` for SHORT, `int` or `long` for LONG; any number but `nint` / `nuint` for DOUBLE, `BigInteger` included, and on the `netstandard2.0` build not `Half`, `Int128` or `UInt128` either (ledger 652); an `IList` for LIST; a `System.Type` for CLASS, the client's own serializer and deserializer keys excepted, whose value is a function, §4 **Serializers**) or the string Java would parse. The binding checks the type against the key's Java `ConfigDef` type (`Internal/ConfigTypes.g.cs`, generated from `kafka/` by `cargo xtask generate-error-codes`) and sends a text the core parses to the value Java's `parseType` gives (integers and `decimal` as digits, a `double` as "G17"; the core rounds); a wrong type, a `null` the key's validator refuses or a `null` key throws `ConfigException` (code −10) with Java's message, before any P/Invoke. For a PASSWORD key that message shows the value as `[hidden]`, the text of Java's `Password.toString()` *(deviation: Java and Python print the value's text, which can be the password itself: here a `char[]` or `byte[]` prints element by element)*. Any other `null` leaves the key out, so the core's default applies. The value itself (ranges, valid strings, number text) is the core's to check, and the core's errors are `ConfigException` too; unknown keys reach the core, which logs them as unused. The five own-role serializer keys (`key.serializer`, `value.serializer`, `serializer.encoding`, `key.serializer.encoding`, `value.serializer.encoding`; consumer: the deserializer ones) are never sent to the core, as in Python. `Create` reads `key.serializer` / `value.serializer` as a function for a serializer argument that is null, and hands the whole configuration, the encoding keys included, to the `Configure` of each serde it builds (§4 **Serializers**, ledgers 553, 570); for a serializer that is given, its key is not read. *(Deviation from the one law: the type check and the text are Kafka logic, here because the C ABI takes every value as a C string and only the binding sees the object's type, as `python/CLAUDE.md`'s Python conventions record for Python (Implementation over the FFI, exception 2); and a `null` the validator accepts is "not set" where Java holds `null` (ledger 272). Goes when: the C ABI takes typed config values.)* | wiring the constructor (M22/P1) |
| **Error granularity** | One class per Java exception class, with Java's parent and namespace (§2, §3's `KafkaException` hierarchy row, ffi §A5), generated as Python's are; this replaces decision 14's flat `KafkaException` (`dotnet/design/history/M22/P1-error-hierarchy-parity/PLAN.md`). Two stay hand-written: `KafkaException` and **`RecordDeserializationException : SerializationException`** (M19/P1, decision 22), thrown by `Poll` for a key or value that fails to deserialize when no record precedes it (decision 11). **`SerializationException : KafkaException`**, which the built-in serdes throw on malformed input, is generated. **`ConfigException : KafkaException`** (Java's `common.config` class, −10) is generated too: the real clients' `Create` throws it for a configuration value the binding refuses, a serde key's value included (a missing or `null` one when no serde is given, or one that is not a function of the client's serde interface), and it is the type of the core's −10 (§4 **Config**). | a user classifies by class, as in Java and Python |
| **Interceptors** | Defer; reserve the Java-shaped name. | a concrete need |
| **Nullable reference types** | `#nullable enable` project-wide; annotate the P/Invoke surface precisely. | project setup |

### Sync vs async — the governing rule

Decide from the **Java implementation** (`AsyncKafkaConsumer` / `KafkaProducer`),
never from the Javadoc, the interface, or the method name. Under KIP-848 the
consumer is an event loop: the app thread enqueues an event and *waits for the
background thread to apply it*, so `subscribe`, `assign`, `seek`,
`seekToBeginning`/`seekToEnd`, `pause`, `resume`, `unsubscribe` and `currentLag`
all **block** despite reading as instantaneous (classic-consumer intuition does
not transfer). **If you cannot check, assume it blocks.** (Since M19/P1 `seek` and
`currentLag` follow this rule too: decision 22, ledger 103.)

| Java signal | C# |
|---|---|
| **Blocks** — `addAndGet` · `processBackgroundEvents` · `getResult` · `result.await` · `waitOnMetadata` | `Task`/`Task<T>` on the async interface, `CancellationToken`; name mirrors Java (no `Async` suffix) |
| **Returns `Future<T>`** — even if it barely blocks (`send`) | `Task<T>` on the async interface; name mirrors Java (no `Async` suffix). Exception: the producer's `send` yields `AsyncKafkaFuture<RecordMetadata>` (whose `Get()` returns a `Task<T>`) from its admission `ValueTask` — M11/P3.6, §3 idiom map. The sync `IProducer.Send` returns `KafkaFuture<RecordMetadata>` (a blocking `Get()`) — M11/P4.2. Admin (M15/P14): every RPC returns its Result at once, as in Java; the Result holds one `KafkaFuture<T>` per key on `IAdmin` and one `AsyncKafkaFuture<T>` per key on `IAsyncAdmin`. Only `Close` waits. |
| **Takes a completion callback** — even if non-blocking (`send(record, Callback)`, `commitAsync(OffsetCommitCallback)`) | `Task`/`Task<T>` on the async interface. The `Task` **replaces** the callback **only when the two carry the same information, at the same point, with the same arity**; where they do not, the callback-taking overload is kept **in addition** to the `Task`. **The test — does the callback deliver payload, ordering, or a signature the `Task` cannot?** If yes, keep both and record the reasoning in the phase PLAN (a concise comment at the site only where it is needed, §4 Comments). Two carve-outs are in force: **(1) `commitAsync(OffsetCommitCallback)`** — the callback delivers the **offsets the commit applied to**, which a `Task` returning `void` cannot express, and `commitAsync` is one half of a Java sync/async **pair** whose other half (`commitSync`) already owns the `Task` mapping (`Commit`, M5/P6) → see the §4 **commit-callback divergence** (M9/P7). **(2) `send(record, Callback)`** — Java's **second** `send` overload *still returns the `Future`* (`Producer.java:86`), so the callback is an **additional** parameter, not an alternative; dropping it removes one of Java's two `send` signatures outright. It also fires at a point no `Task` continuation can occupy: **before** the future's waiters are released (`ProducerBatch.java:303-323`), and with a **-1 placeholder metadata** rather than the fault the `Task` carries (`Callback.java:28-33`) → see the §4 **delivery-callback divergence** (M14/P1). Note this row governs **one-shot** completions only; a **multi-shot registration** (a rebalance listener) is never expressible as a `Task` and is out of its scope entirely. |
| Non-blocking **getter** | sync **method**, Java's name (ledger 365) |
| Non-blocking **action**, no completion signal | sync plain **method** |

**M15/P14: `Task` or `AsyncKafkaFuture` on an async interface**

- a. `Task` when the Java method itself blocks. The method call is the wait. Example:
  `Task Flush(CancellationToken)` on `IAsyncProducer`, against `void Flush()` on `IProducer`.
- b. `AsyncKafkaFuture` when Java hands you back a `Future` object to wait on later. Example:
  `AsyncKafkaFuture<T>` inside `AsyncCreateTopicsResult`, against `KafkaFuture<T>` inside
  `CreateTopicsResult`.

**Futures (M19/P1, decision 32).** As in Java and Python, a failed future's `Get()`,
`Get(TimeSpan)`, `Get(CancellationToken)` and `GetNow` throw
`Confluent.Kafka.ExecutionException`, and the async `Get` tasks fault with
it: its `InnerException` is the stored failure and its message the failure's Java `toString()`
(`<class>: <message>`, the class alone when there is no message). This replaces the earlier
rethrow-unchanged deviation (decision 18). An `OperationCanceledException` given as the error of
an ordinary future cancels it, so it is thrown as it is, as Java's `KafkaFutureImpl.get` throws a
stored `CancellationException`. A send's future cannot be cancelled, so there it is a failure like
any other and goes inside the `ExecutionException`, as Java's `FutureRecordMetadata` wraps every
error (an `ErrorNext(new OperationCanceledException())` included). `WhenComplete` actions, `ThenApply`
functions' dependants, the delivery and commit callbacks and `ToCompletionStage()` see the failure
itself, never the wrapper.

*(Decision 32 = yes, Agreed 2026-10-17; classes since M25/P3, ledger 626–637.)* `KafkaFuture<T>`,
`KafkaFuture`, `AsyncKafkaFuture<T>` and `AsyncKafkaFuture` are `public abstract class`es, as Java's
`KafkaFuture<T>` is, that carry Java's `KafkaFuture` members, in Java's order:
the statics `CompletedFuture` and `AllOf`, `ThenApply`, `WhenComplete`, `Cancel`, `Get()`,
`Get(TimeSpan)`, `GetNow`, `IsCancelled()`, `IsCompletedExceptionally()`, `IsDone()`, and `ToString` in
Java's `KafkaFutureImpl` format, every one a method (ledger 365). `BaseFunction` and `BiConsumer` are delegates nested in
`KafkaFuture`. Each future is one object: its flavour's internal sealed engine, `KafkaFutureImpl<T>` or
`AsyncKafkaFutureImpl<T>`, which holds its fields and logic in a `FutureState<T>` (ledger 626, 629). The
constructors are `private protected`, so users cannot derive from the futures (ledger 628). There is no default
value: `default(KafkaFuture<T>)` is `null`. Equality is identity (ledger 633). A `null` future given to `AllOf`
or to a Result's `All()` throws `ArgumentNullException` "futures must not contain null" (ledger 634). The
engine synchronizes on the future object itself, so a user's `lock (future)` can delay its completion and every
later one of the same client, and a `Get()` inside it can wait forever: do not lock on a future (ledger 631).
Deviations, each recorded:
- `Get(CancellationToken)` is added (no Java twin). It ends only that wait, never the future.
- The non-generic futures are Java's `KafkaFuture<Void>`: their `ThenApply` takes a `Func<R>` and
  their `WhenComplete` an `Action<Exception?>`, because .NET has no `Void`. `KafkaFuture<T>`
  derives from `KafkaFuture` (the same future, ledger 627), so `AllOf` takes mixed types, and
  `AllOf<T>(params KafkaFuture<T>[])` takes an array of one type (ledger 632). The async classes match.
- `ToCompletionStage()` exists on the async classes only. It returns the future's own `Task`, the
  same on every call, which faults with the failure itself; `Get()` returns a different `Task`,
  which faults with the `ExecutionException`. The sync classes hand out no `Task`. *(Q13 = (a),
  ledger 45.)*
- The async `Get` forms return a `Task`; no future has a `GetAwaiter`.
- A timeout throws Java's `TimeoutException` (`Confluent.Kafka.TimeoutException`, a
  `System.TimeoutException`): with no message, as `CompletableFuture.get`, and for a send's
  future with `FutureRecordMetadata`'s "Timeout after waiting for <ms> ms.", the milliseconds
  truncated. A negative or zero timeout checks once, as Java;
  `Timeout.InfiniteTimeSpan` waits like `Get()`. A cancelled future throws
  `OperationCanceledException`.
- A send's future is the same type. Its `Cancel(bool)` returns `false` and changes nothing, and
  `IsCancelled()` is `false`, as Java's `FutureRecordMetadata`. Nothing cancels a send's future:
  the `Send` token acts only on the first stage (§4 Cancellation row), and
  `Get(token)` ends only that wait.
- `CreateTopicsResult`'s (and `AsyncCreateTopicsResult`'s) `Config(topic)`, `TopicId(topic)`,
  `NumPartitions(topic)` and `ReplicationFactor(topic)` for a topic not in the request return what the C accessor returns: a
  future failed with `IllegalArgumentException` ("Topic <topic> was not part of the createTopics
  request"), which `Get()` throws inside an `ExecutionException`. Java's accessor dereferences the
  missing key and throws `NullPointerException` at the call. Python does the same as .NET (root
  `CLAUDE.md` Futures). Goes when the C ABI answers as Java's accessor does.

`ThenApply` functions and `WhenComplete` actions run where the future completes: the producer's
completion thread; the admin client's drain thread; the thread whose state read (`GetNow`,
`IsCancelled()`, `IsCompletedExceptionally()`) settles a done admin future before its delivery runs
(`IsDone()` only reads); the closing thread, for the deliveries that destroy fires; or inside the
call when the future is already done. This replaces the narrower surfaces ruled in M11/P3.6 (D4,
D6), M11/P4.2 (D7) and M15/P14 (§1.4), and closes FU-4.

Any **one** trigger is enough — blocking is just the most common of the three.

**Stays sync on the consumer — exactly these:** `Assignment()`, `Subscription()`,
`Paused()` (Java's methods, as every getter is, ledger 365; each returns a fresh owned
snapshot per call), `GroupMetadata()` (without `group.id` it throws
`InvalidGroupIdException` (24) with Java's message, after the closed check and
before the C call, as Java's `throwIfGroupIdNotDefined` and Python's `InvalidGroupIdError`
do; ledger 105), `Wakeup()`, `Metrics()`
(**shipped M9/P2** — `IReadOnlyDictionary<MetricName, IMetric> Metrics()`, Java
`metrics()`; on `KafkaConsumer` and `AsyncKafkaConsumer` it makes no owner check, as Java's
takes no `acquire()`, and holds only the use that keeps the handle alive; the core answers it
while an op holds its flag, BH:30592-30606 at `3f8a5bc6`; the mocks wait, as Java's
`synchronized` mock; after close it throws, the call-site list below §3's idiom map), and
`EnforceRebalance(string? reason
= null)` (a no-op that only logs under KIP-848; one method collapses Java's two overloads). It
makes no owner check and, once the consumer is closed, returns without calling the core, as Java's
only logs. *(Recorded: the core still refuses it with -2, a `ConcurrentModificationException`, while
another op holds its flag. Goes when the core's `enforce_rebalance` takes no flag.)* `Seek` and `CurrentLag` are not on
this list since M19/P1: both block in Java, so each is a `Task` on `IAsyncConsumer` and a
blocking member on `IConsumer` (decision 22, ledger 103). There is no `ClientId()` since
M19/P1: Java's `clientId()` is package-private and Python has no `client_id()` (ledger 102). **On the
producer:** `Metrics` (**shipped M11/P8** — `IReadOnlyDictionary<MetricName, IMetric> Metrics()`,
Java `metrics()`, on **both** `IProducer` and `IAsyncProducer`; it maps **no**
concurrent-access null — the producer ABI documents none, it takes the core `Mutex` and blocks —
so its defensive null guard carries a producer-accurate message, decision D-5; it holds the core's
producer metrics only, none of Java's network and app-info metrics: not the connection,
authentication, request and I/O metrics Java's `Selector` adds to `producer-metrics`
(`connection-count`, `request-total`, ...), not the per-node `producer-node-metrics` group and not
the `app-info` group *(recorded gap; Python's binding returns the same set. Why: the core registers
none of them. Goes when: the core does)*).
`BeginTransaction` is not on this list: it waits while the core drains
the queued sends, so it is a `Task` on `IAsyncProducer` (§4 **Producer transactions**).
Everything else is async. Java's three KIP-714 members, `clientInstanceId(Duration)`,
`registerMetricForSubscription(KafkaMetric)` and `unregisterMetricFromSubscription(KafkaMetric)`,
are on neither the producer nor the consumer, sync or async *(recorded gap, as Python's, whose
producer module lists the three as not generated. Why: the C ABI has no entry point for them. Goes
when: it has)*.

⚠ **`Seek` / `CurrentLag` (M19/P1, decision 22, ledger 103).** Both block in Java (an
`addAndGet` event round-trip). `IAsyncConsumer.Seek` returns a `Task` over `seek_*_cb`, as
Python's async `seek` does, and `IConsumer.Seek` calls the blocking form.
`IAsyncConsumer.CurrentLag` returns a `Task<long?>` over `current_lag_cb`, as Python's async
`current_lag` does, and `IConsumer.CurrentLag` calls the blocking form; inside a callback it goes to
`ConsumerHandle_current_lag`. The lag wait is not wakeable, as Java's `currentLag` sets no
active task: a cancelled token sends no `Wakeup()`, and the `Task` ends with
`OperationCanceledException` once the lag call has ended, as Python's async `current_lag` does
(`python/confluent_kafka/consumer/_base.py:1425-1429`, `:1159-1212` at `3f8a5bc6`).
`Seek(tp, long)` keeps Java's negative-offset guard (`IllegalArgumentException`,
`"seek offset must not be a negative number"`); the core makes the same check
(`rust/src/consumer/internals/async_kafka_consumer.rs:6067-6070` at `3f8a5bc6`). This replaces
the M5/P7 sync-`Seek` divergence.

⚠ **The ABI must be able to honor it.** Where Java blocks but the ABI exposes only a blocking
entry point, wrapping that call in `Task.Run` would be sync-over-async (forbidden, ffi §B7). At
`3f8a5bc6` every blocking consumer op this binding exposes has a `_cb` twin, so no consumer
method is left that the async flavor cannot honor.

⚠ **§4 divergence — the rebalance listener (M9/P6; the async form M19/P1).**
`IConsumerRebalanceListener`'s three methods return `void`, and both consumers take it. The
async consumer also takes `IAsyncConsumerRebalanceListener`, whose three methods return
`Task`, as Python's async consumer accepts `async def` listener methods. Java has only the sync
form. Either way, the rebalance (and the operation that triggered it) does not advance until
the method's result is reported. Every listener method reports through
`kafka_consumer_Consumer__set_callback_result`: a sync method when it returns, an async one
when its `Task` completes, from any thread. The drain thread never waits on a listener's
`Task`.

Threads: on the sync consumer a listener runs on the calling thread, inside the blocking call
(Java parity). On the async consumer it runs on `confluent-kafka-consumer-pump`; a sync
listener there runs inline, and an async listener's continuation runs wherever its `Task`
completes. The sync consumer takes the sync listener only.

Java's `onPartitionsLost` default (delegate to revoked) cannot live on an interface: C#
default interface methods need .NET Standard 2.1, and the floor is netstandard2.0. Rule 10 puts it in
`ConsumerRebalanceListenerExtensions` and `AsyncConsumerRebalanceListenerExtensions`;
`IConsumerRebalanceListenerWithPartitionsLost` and `IAsyncConsumerRebalanceListenerWithPartitionsLost` replace it
(M23/P5). A listener calls
back into its own consumer directly, and the consumer routes the call to the core's handle
(ledger 114; the §4 reentrancy row below).

This is a multi-shot registration, so the "takes a completion callback → the `Task` replaces
the callback" row above does not apply: a listener is bound to a subscription and fires N
times. This replaces roadmap Q6 / divergence D1 for the async consumer.

⚠ **§4 divergence — the commit callback is SYNC (with an async form on `IAsyncConsumer`,
M19/P1), and runs on the caller (`IConsumer`) or the drain thread (`IAsyncConsumer`) (M9/P7;
decision 27).** `IOffsetCommitCallback.OnComplete` returns `void`, not `Task`, on both consumer
flavors. Across the ABI it reports through `kafka_consumer_Consumer__set_callback_result`, as a
listener method does (BH:3778-3792 at `3f8a5bc6`). On `IConsumer` it runs inline on the caller,
inside the blocking call that delivers it; on `IAsyncConsumer`, on
`confluent-kafka-consumer-pump` (decision 27). Java's `onComplete` is `void`. On
`IAsyncConsumer`, `CommitAsync` also takes `IAsyncOffsetCommitCallback`, whose `OnComplete`
returns `Task`, as Python's async consumer accepts an `async def` commit callback (M19/P1,
ledger 47); see the async form below; §3's row previously read "(async)", describing the
**Rust core's** trait.

An exception raised by the callback propagates out of the consumer call that ran it (`Poll`
wraps it in `KafkaException`, `Close` in 'Failed to close kafka consumer', `Commit*` rethrows it
as is), as Java and Python do (decision 12); the callbacks queued behind it run at the next such
call. Two error surfaces stay distinct: the exception `CommitAsync` throws on `IConsumer`, or
with which its `Task` faults on `IAsyncConsumer`, is a commit-**initiation** failure; the
`exception` delivered to `OnComplete` is the **commit's** outcome.

This is a **one-shot** completion, so — unlike the listener — the "takes a
completion callback → the `Task` replaces the callback" row *would* textually
apply; the **§4 sync-vs-async table's ⚠ exception** (third row) is what carves it
out, on the grounds that the callback carries offsets a `Task` cannot.

⚠ **Recorded sub-divergence — `CommitAsync(callback)` rejects a `null` callback
that Java accepts.** Java's `commitAsync(OffsetCommitCallback)` accepts `null`
(equivalent to `commitAsync()`); this binding throws `ArgumentNullException`. The
parameter is non-nullable under `#nullable enable`, `CommitAsync()` already
expresses "no callback", and ffi §B5 mandates precondition validation before the
FFI call — so accepting `null` would add a second spelling of an existing member
while weakening the annotation. Deliberately stricter than the reference, recorded
rather than silent. Note the **other** overload is deliberately *not* stricter: on
`IConsumer`, `CommitAsync(offsets, null)` **is** honoured, as Java's
`commitAsync(Map, null)`; on `IAsyncConsumer` it is ambiguous (the async form below).

**The async form (M19/P1, ledger 47).** On `IAsyncConsumer`, `CommitAsync` also takes
`IAsyncOffsetCommitCallback`, whose `OnComplete(offsets, exception)` returns `Task`, as
Python's async consumer accepts an `async def` commit callback. Java has no async form, and
`IConsumer` takes the sync callback only. It runs on
`confluent-kafka-consumer-pump`, which does not wait for its `Task`. When the `Task` ends,
its continuation reports through `kafka_consumer_Consumer__set_callback_result`, from any
thread. The call that delivers the callback waits for that report, and an exception from
the `Task`, a cancel included, propagates out of that call as a sync callback's does. The
core delivers the next commit callback only after the previous one reported, so they start
one at a time, in commit order. One case differs: a callback that a blocking commit on the core's
handle runs is reported at once and its `Task` runs on, so the callbacks after it may start
before it ends; the call that delivered the outer callback waits for the `Task`, then throws its
exception, wrapped as that call wraps a callback's, while a `Poll` returns its records and the
next awaited call throws it, as Python does (ledger 52;
`python/confluent_kafka/consumer/async_consumer.py:184-194`, `:515-526` at `3f8a5bc6`). A
`null` async callback throws `ArgumentNullException`. On `IAsyncConsumer`,
`CommitAsync(offsets, null)` is ambiguous and does not compile: write
`CommitAsync(offsets, (IOffsetCommitCallback?)null)`, Java's `commitAsync(Map, null)`.

⚠ **§4 divergence — the delivery callback is SYNC (with an async form on `IAsyncProducer`,
M19/P1), and the callback-taking `send` is kept ALONGSIDE the future (M14/P1; mechanism changed
in M19/P1).** `ICallback.OnCompletion` returns `void`, not `Task`, and both `IProducer`
and `IAsyncProducer` carry a **second** `Send` overload taking it, declared identically on each,
with no shared base (the M11/P8 D-6 `Metrics()` precedent). Java's second `send` signature
*still returns the `Future`* (`Producer.java:86`), so the callback is an **additional** parameter,
not an alternative. Since M19/P1 it crosses the ABI as one `Callback_t` per record (ffi §A6,
decision 10). The parts, each decided against the Java source:

- **Thread.** It runs on the producer's completion thread (`confluent-kafka-producer-completion`
  or `confluent-kafka-producer-pump`), .NET's analogue of the "background I/O thread" Java
  documents (`Callback.java:20-21`), on both surfaces: inside `__execute_callbacks`, or, on
  `IAsyncProducer`, as a chain step behind a running async callback (ffi §A6). So one
  producer's callbacks never overlap each other. A callback still pending when the producer is
  destroyed runs on the thread that destroys it (§4 **Close/Dispose**). The sync form is `void`,
  so the pump never waits on it past its return. The async form (below) returns a `Task`; the
  pump thread does not wait for it, but every later completion of the producer waits until it
  ends. One instance shared across two producers can run on both threads at once. The one
  exception: for a serializer's `ApiException`, `KafkaProducer` / `AsyncKafkaProducer` run it
  once inside `Send`, on the caller's thread (behind an awaited serializer, on the thread that
  ended the serialization), with Java's placeholder metadata, before the failed future is
  returned, as Java's `doSend` does; nothing crosses the ABI (§3, the serializer's throw). The
  mocks rethrow that exception from `Send`, or, behind an awaited serializer, end the first
  stage with it.
- **Ordering.** It runs **before** the delivery awaiter is released / before `Get()` returns,
  mirroring `ProducerBatch.java:303-323` (value set → callbacks → `done()`), as Python
  does (`_complete` runs the callback, then `complete_record`).
- **Non-null metadata.** The delivered `RecordMetadata` is **never null**: on the failure path it is
  Java's `-1` placeholder (`KafkaProducer.java:1597-1599`, contract at `Callback.java:28-33`), as
  the core delivers it (offset -1, `rust/src/ffi/producer/callback.rs:29-30` at `0035d9ff`).
  Python's `on_delivery` receives `None` on failure, so this is stricter than Python.
- **Which outcomes fire it.** Every record the core accepted fires it exactly once, success or
  failure. On `KafkaProducer` / `AsyncKafkaProducer`, a record the core refuses before the append
  with an `ApiException` (the metadata wait timing out, `RecordTooLargeException`) fires it once too
  and fails its future, as Java's `doSend` does, but through the callback queue, on the completion
  thread: when `Send` returns, or the async `Send`'s first stage completes, the callback may not
  have run yet and the future may not be done, and a running callback delays both *(recorded
  deviation, as Python's: Java's `doSend` runs the callback inside `send`, on the caller's thread,
  and returns a future already done. Why: the core reports a record's callback only through the
  producer's callback queue, which the completion thread runs. Goes when: the core runs the callback
  of a record it refuses inside the send call)*. A serializer's `ApiException` on `KafkaProducer` /
  `AsyncKafkaProducer` fires it once, where **Thread** (above) says. On the mocks a send exception
  set with `SendException`, an `ApiException` included, fires nothing: it is thrown from `Send`,
  or ends the async `Send`'s first stage, before any callback is registered, as Java's
  `MockProducer.send` throws it. Any other refusal before the append fires nothing: the sync `Send`
  throws, and the async `Send`'s first stage faults. When the send reports an error, the callback
  may still fire later, once, if the record reached the accumulator (Java's `doSend` appends the
  record with its callback before `maybeAddPartition` fails; BH:38221-38227, BH:38251-38254). So an
  error from `Send` does not prove the callback will not fire. A record that `Close` fails while it
  waits for metadata or buffer memory ("Producer closed while send in progress") fires nothing
  (ledger 70): Java's `doSend` rethrows that `KafkaException` without the callback.
- **Exactly-once, per record.** Invoked unconditionally, also for a record whose `Get` wait was
  abandoned (CLAUDE.md §9.5). The pull-pump's recorded residuals (teardown and pump-window drops)
  are gone with the pump: the core fires every accepted record's callback, at the latest during
  destroy, which runs on the closing thread (§4 **Close/Dispose**).
- **A `Get()` from inside the callback** on the record's own future waits, and never returns, as
  in Java and Python (decision 39). `Get(TimeSpan)` and `Get(token)` end as usual.
- **Throwing.** An exception the callback throws is reported to the core through `local_callback`
  (the core logs it and leaves the record's outcome unchanged) and written once to
  `System.Diagnostics.Trace` (decision 20). It never faults the record's future or another
  record.

**The async form (M19/P1, ledger 47).** `IAsyncProducer` also takes `IAsyncCallback`,
whose `OnCompletion` returns `Task`, as Python's async producer accepts an `async def`
callback. Java has no async form, and `IProducer` takes the sync callback only. The pump calls
it and does not wait for its `Task`. While its `Task` runs, every later completion of the
producer waits behind it, in completion order, whatever callback its send has (async, sync or
none), as Python's does; the producer keeps one such queue (Python keeps one per event loop).
When the `Task` ends, on the pump: the callback is reported through
`kafka_producer_Producer__set_callback_result`, a fault or a cancel as a `local_callback`
error carrying the exception, traced once; then the record's future completes; then the next
queued completion is handled. The record's outcome does not change. `Close` waits for the
report; `Flush` and a transaction commit or abort wait for it when they succeed. From inside
the callback on `AsyncKafkaProducer`, after an `await` too: `Flush` throws Java's "may lead to
deadlock" message; `Close` closes with a 0 ms timeout and Java's warning, and returns at once; a
transaction commit or abort fails after `max.block.ms` with Kafka's `TimeoutException`
(`Confluent.Kafka.Common.Errors`).
`AsyncMockProducer`'s Java mock has no such rules, but after an `await` the core cannot see the
callback. There `Close` returns at once; `Flush` completes the mock's pending sends and returns
without waiting for their reports, as Java's and Python's mock `flush()` do
(`ffi-marshalling.md` §A7); and a commit or an abort ends with the same `TimeoutException`, a
recorded deviation. A callback that awaits
`Get()` of its own record, or of any later record of the producer, never ends. A `null`
callback, of either form and on all four producers, means no callback: the record is sent as
`Send(record)` sends it, as Java's `send(record, null)` and Python's `callback=None` do. On
`IAsyncProducer` a bare `Send(record, null)` does not compile, since it matches both callback
overloads, so a caller casts the `null`.

⚠ **§4 reentrancy row — the core's handle is host scaffolding that restores a Java
behavior, not new API surface (M9/P8; DoD #7).** The core's `ConsumerHandle` has
**no Java counterpart**, and that needs stating
plainly rather than being discovered in review. Java needs none: its callbacks run
on the polling thread, where `KafkaConsumer.acquire()` is *reentrant*, so a listener
simply captures the `consumer` variable and calls `consumer.commitSync()` from
`onPartitionsRevoked` (`consumer-threading.md` §31). The C ABI cannot flatten that —
its single-owner access guard is held for the whole operation that fired the
callback, so the consumer's own C API is rejected with `ConcurrentModification` from
inside one. The handle is the sanctioned route around it, and it exists **because**
the shape was flattened at the ABI (`dotnet/.claude/rules/bindings.md §1.2`), which is exactly the
"scaffolding that supports the shape and adds no Kafka behavior" the mental model
allows. Python uses the same core handle for the same reason, but privately: a consumer
call made inside a callback goes through it, and Python has no public handle type
(`python/confluent_kafka/consumer/_base.py:701-718`, `:1645-1720` at `3f8a5bc6`). .NET has no
`ConsumerHandle` class either: a consumer call made inside a callback goes through the internal
`NativeConsumerHandle` over the core's handle, as Python's does (ledger 114), so a listener calls
`consumer.Commit()` as Java's listener does (`ffi-marshalling.md` §B1).

Three consequences worth stating with it:

- **The routed set is the core handle's** (KIP-1306's `RebalanceConsumer` plus `wakeup`). It
  has no `Poll` / `Subscribe` / `Unsubscribe` / `Assign` / `Close` / `EnforceRebalance` /
  `Subscription` / `Metrics` (`rust/src/consumer/internals/async_kafka_consumer.rs:196-209` at
  `3f8a5bc6`). Inside a callback the consumer routes every call the handle has a form of to it,
  timed forms included, as Python's `_reentrant` does (ledger 163;
  `python/confluent_kafka/consumer/_base.py:1823-1923` at `dd826c17`); `ffi-marshalling.md` §B1
  lists what is refused and what goes to the core.
- **On a `KafkaConsumer`, the handle's operations other than `Wakeup`, `Assignment` and `Paused`
  work only inside a callback the consumer is running** (a listener method or an `OnComplete`).
  Elsewhere they throw `ConcurrentModificationException` (the core's -2) with the core's message,
  whose first sentence is Java's `acquire()` text; from another thread, call `Wakeup()`. A
  `MockConsumer` handle is not gated, as Java's `MockConsumer` has no `acquire()`
  (BH:30638-30659 at `3f8a5bc6`; ledger 104).
- **It holds its consumer weakly** (the core's handle does). Once the consumer is destroyed, a
  handle op fails with `IllegalStateException` (the core's -4). The handle does not keep the
  consumer alive and does not defer its destroy. This replaces P8-D1 (M19/P1, ledger 34).

**Exception — Java sync/async pairs (the commit family; M5/P6, changed in M19/P1 by
decision 13).** Where Java ships an explicit pair (`commitSync` + `commitAsync`), keep **both**,
mapped from Java's blocking behavior (the idiom map), not from Java's name:

- **`Commit(...)`** = the **confirming** commit: Java `commitSync`, `commitSync(Map)` and their
  `Duration` overloads (decision 22); Python `commit()`. On `IAsyncConsumer` it is `Task
  Commit(...)` over `commit_sync*_cb`, completed on the drain thread; on `IConsumer` it is a
  blocking `void Commit(...)` over `commit_sync*`. When it returns (or its `Task` completes), the
  commit landed.
- **`CommitAsync(...)`** = Java `commitAsync()`, `commitAsync(cb)` and `commitAsync(Map, cb)`;
  Python `commit_nowait()`. Java's `commitAsync` does not wait for the commit. On `IConsumer` it
  is `void CommitAsync(...)` over the plain `commit_async*` forms, which return once the commit is
  started. On `IAsyncConsumer` it is `Task CommitAsync(...)` over `commit_async*_cb`: the `Task`
  completes when the core has accepted the commit, and the commit's outcome still reaches the
  callback (decision 13); two more overloads there take `IAsyncOffsetCommitCallback` (ledger 47).
  It is not on `IConsumerCommon` any more, because the two flavors return different types.
- **Where the commit callback runs:** on `IConsumer`, inline on the caller, inside the blocking
  call that delivers it (`Poll`, `Commit`, `Close`, …); on `IAsyncConsumer`, on the drain thread
  (decision 27).

Naming: `Commit` is Python's `commit()`; `CommitAsync` keeps Java's `commitAsync` name, where
Python's is `commit_nowait()` (`python/CLAUDE.md`, Class family). The map reads Java's *blocking
behavior*, not Java's method name, which is why Java's `commitSync` is our `Commit`. There is
**no** `CommitSync` member.

### Producer transactions

Java's `initTransactions`, `beginTransaction`, `sendOffsetsToTransaction`, `commitTransaction` and
`abortTransaction`, on `IProducer` (`void`) and `IAsyncProducer` (`Task`, with a
`CancellationToken`, `BeginTransaction` included, as Python's async classes make `begin_transaction`
`async def`, where Java's `beginTransaction` returns at once).
Each calls its `_cb` twin and waits on a managed `Completion` or `TaskCompletionSource`
(`ffi-marshalling.md` §A7), `BeginTransaction` included, so it waits while the core drains the
sends already handed over (root `producer-transactions.md` §13). The core makes every check, with
Java's class and message; the binding adds only its closed check, first, as for every producer
call, and on `SendOffsetsToTransaction` the consumer commit's check of the offsets' contents
(`ArgumentException` "Topic names must not be null." / "Offset value must not be null."), since
the map is built from the managed dictionary. With an empty `offsets` the real producers return at
once without checking the transaction state, as Java's `KafkaProducer` does; the mocks check it
first, as Java's `MockProducer` does. `SendOffsetsToTransaction` passes the core's own `ConsumerGroupMetadata` handle, which the
object keeps from the consumer that gave it, the mocks' included. Group metadata is the interface
`IConsumerGroupMetadata`, as Java's class becomes in Kafka 5.0 (KIP-1136), so an implementation of the user's own
can be passed too: its four values are read once, on the calling thread (a null group id or member id refused with
`ArgumentNullException`, as Java's class refuses it, and a NUL with `ArgumentException`), and registered with the core
for that call through `kafka_consumer_ConsumerGroupMetadata_new` (ffi-marshalling.md §A6).
Recorded deviations:

- **Overlapping calls.** A transaction call while the core still runs another one's operation on
  the same producer throws the core's `ConcurrentModificationException` "Transactional methods of
  KafkaProducer are not safe for concurrent access."; Java has no such check. The core releases its
  flag before a commit or an abort waits for the delivery reports, so a call made during that wait
  is not refused.
- **Cancellation and retry.** A token already cancelled throws `OperationCanceledException` at
  the call. A token that fires later ends only the wait; the operation runs on in the core, as
  after Java's `max.block.ms` timeout, and a later call gets what the core answers: while the
  core still runs the operation, `ConcurrentModificationException` (above; Java's retry would join the
  pending result, Python's async producer answers as .NET does); once the core has timed it out,
  Java's rules (the same call joins the pending result, another one throws
  `IllegalStateException` "Cannot attempt operation `X` because the previous call to `Y` timed out
  and must be retried"); once it has succeeded, whatever the core answers for a new call (on the
  mocks, `InitTransactions` again throws "MockProducer has already been initialized for
  transactions."). Only `IAsyncProducer` takes a token.
- **Order of the null checks.** `SendOffsetsToTransaction` checks for a closed producer first, then a
  null `groupMetadata` (`IllegalArgumentException` "Consumer group metadata could not be null"), then
  a null `offsets` (`ArgumentNullException`), then the state, on all four classes. Java's
  `KafkaProducer` and `MockProducer` check `groupMetadata` before the closed check (the mock with
  `NullPointerException`), and Java's mock checks a null `offsets` only after its closed and state
  checks. A group metadata of the user's own is read right after the null `groupMetadata` check, so a
  null group id or member id (`ArgumentNullException` with the messages of Java's constructor, "group.id
  can't be null" and "member.id can't be null") or a NUL in one of its strings throws before a null
  `offsets` and the state, on all four classes. Java's `KafkaProducer` reads the group metadata before
  its own checks too, but Java's `MockProducer` reads it only after its closed, fencing and transaction
  checks and its injected exception: here the core makes those in the call that takes the values.
- **From a delivery callback.** From a sync delivery callback on `KafkaProducer` and
  `AsyncKafkaProducer` each of the five calls ends after `max.block.ms` with Kafka's
  `TimeoutException`, `BeginTransaction` included, where Java's `beginTransaction` returns at
  once (Python's does the same as .NET); from an async callback after an `await`, a commit or an
  abort does (`ffi-marshalling.md` §A7). On the mocks the five calls complete from a delivery
  callback, as Java's mock completes them, with one exception: from a callback the core cannot
  see (on `AsyncMockProducer`, a sync callback or an async callback's synchronous part queued
  behind an async callback, or an async callback after an `await`), `CommitTransaction` and
  `AbortTransaction` wait for that callback's own report, so they end after `max.block.ms`
  (60000 on a mock) with Kafka's `TimeoutException` *(recorded deviation from Java's mock; it
  goes when the core has a commit and abort form that skips the report wait)*. The other three
  take the blocking form there, which waits for no report, and complete at once (§A7).
- **A serializer's fatal error** does not make a transactional producer fatal (§3, the
  serializer's throw).

The mocks carry Java's `MockProducer` transaction controls (§3 sketch), over the core mock's
`kafka_producer_MockProducer_*` functions:
- The five setters take `Exception?`, as `ErrorNext` does, since Java's fields are
  `RuntimeException`; the call throws the same instance, and `null` clears it.
- The flags, `CommitCount()`, `ConsumerGroupOffsetsHistory()` and `UncommittedOffsets()` are
  methods, as every Java getter is (ledger 365); the last two copy a native container out, so
  every call returns a fresh copy.
- Java's public fields `sendException`, `flushException`, `partitionsForException` and
  `closeException`, like the five transaction ones, are setters named after the field
  (`SendException(Exception? sendException)`), with no `Set` prefix (§3 Java names, rule 5)
  *(Python's are `set_<field>`)*; CKRDA0013 checks them.
- `UncommittedRecords()` and `History()` are left out: the ABI's records hold the serialized
  bytes, and the binding cannot turn them back into typed `TKey` / `TValue` records (§3, clipped to
  today's ABI). `HistoryCount()` stands in, so the ports of Java's history tests check
  `HistoryCount()`, not the records.

### Threads and teardown (M19/P1)

**Callback threads.**
- One `CompletionThread` per client drains `__execute_callbacks`, woken by the notify hook.
- Names: sync producer `confluent-kafka-producer-completion`; async producer
  `confluent-kafka-producer-pump`; sync admin `kafka-admin-client-thread`; async admin
  `confluent-kafka-admin-pump`; async consumer `confluent-kafka-consumer-pump`. The sync consumer
  has no thread: it uses the blocking forms, and listeners run on the caller.
- The notify hook only signals.
- Never call a client's `_destroy` inside `__execute_callbacks`.

**Close/Dispose**, in this order:
1. refuse new calls;
2. close;
3. stop and join the drain thread;
4. wait for in-flight uses;
5. destroy on the closing thread;
6. dispose the serializers or deserializers the producer or consumer was given that are `IDisposable`,
   key then value, on the same thread (§4 **Serializers**), or, when a `Poll` is still deserializing, by the last such
   `Poll` after it ends (ledger 449); a producer whose async callbacks of serializer failures still run, the one
   that closed it included, disposes them once the last of those ends, and its close returns after that, unless it
   is called from inside one of them or from a listener of its record's future. A send still running on another
   thread when the close starts is not waited for: its serializers, its sync callback, and its async callback's part
   before the send returns.

The admin mocks' `Close` does nothing (decision 21); their `Dispose` runs these steps. The producer and
consumer mocks never dispose their serializers or deserializers, as Java's and Python's mocks. A
close from a callback is deferred to the drain thread, after its drain, and step 6 runs with the deferred
steps. A close that is refused and leaves the client open disposes nothing. A SafeHandle reached by
finalization does not destroy: it leaks and writes one `Trace` warning (Java and Python have no
client finalizer), and disposes nothing.

**Consumer deviation (recorded).** The consumer is single-owner: every call is a use of the
thread that makes it, and a call while another thread holds a use throws
`ConcurrentModificationException` ("KafkaConsumer is not safe for multi-threaded access.") before it
reaches the core, as Java's `acquire()` and Python's use table do (ledger 136;
`ffi-marshalling.md` §B1). So:
- `Dispose` from another thread during an op does not throw. It runs: wakeup, wait for the
  in-flight uses, close, join the drain thread (async consumer), destroy. This is a deviation:
  Java and Python reject the second thread, but .NET code expects `Dispose` not to throw. A callback that a close (a
  `Close` of any overload, `Dispose` or `DisposeAsync`) runs must not wait for another thread's `Dispose` or
  `DisposeAsync` of the same consumer, nor for its `Close` while the running close is a `Dispose` / `DisposeAsync`:
  those calls wait for the close (ledger 399).
- An explicit `Close` from another thread during an op throws `ConcurrentModificationException` at
  once and leaves the consumer open, as Java and Python. Call `Wakeup()` first.
- A `Close` from inside a callback (a listener method or a commit callback, after an `await`
  included) throws `ConcurrentModificationException` and leaves the consumer open, on both consumers
  (ledger 113, Python's way: `python/confluent_kafka/consumer/_base.py:195`, `:611-639` and
  `python/confluent_kafka/consumer/consumer.py:620-632` at `3f8a5bc6`). `Dispose` there
  throws the same way on the sync consumers (ledger 120); on the async consumers it schedules
  the teardown and returns at once (ledger 113, §B2 path 2 of `ffi-marshalling.md`).

### Comments (M19/P1, ledger 38)

1. Doc comments (`///`) go only on the public API, on the interface that declares it. An
   implementing or derived member uses `<inheritdoc/>`. A public member that no interface or base
   declares gets one concise `///` summary, because CS1591 requires it. *(Q17 (a).)*
2. Every class, struct and interface, helper and internal ones included, gets one concise
   summary of what it does.
3. Every other comment goes. The one exception is a concise comment for a recorded or very
   important decision or deviation, where it is needed. It states the decision, not its history.
4. No references to Java or Python code with line numbers: line numbers change and cause needless
   edits. A reference may name the class or method.
5. No phase or review IDs in comments (`M11/P3.5`, `D2`, `Critic 42`). The design history holds
   them. *(Q17 (c).)*
6. Copyright headers stay as they are.
7. The rule covers `src`, the tests, `grpc-server`, `soak` and the perf projects. It does not
   cover rule files or design docs. *(Q17 (b), (d).)*
8. Each phase cleans its own area, in one comment-only commit at the end of the phase.

(The lines marked Q17 follow the plan's recommendation, which Pranav agreed on 2026-10-17,
ledger 40.)

---

## 5 · Boundary rules → `ffi-marshalling.md`

The correctness contracts you must not break live in
`.claude/rules/ffi-marshalling.md` (loads for the interop files it lists; read it explicitly otherwise), organized as a **Shared**
part + a **Producer** part + a **Consumer** part (each client reads end-to-end) +
an **Admin** part (what the admin client adds).
Index:

**Part 0 · Shared mechanics**
- §0.1 P/Invoke declarations & type map (`[DllImport]`, `Cdecl`, TFMs)
- §0.2 Native library loading, packaging & AOT
- §0.3 Thread topology & thread-safety (shared framing)

**Part A · Producer** (end to end)
- §A1 Thread model · §A2 Handle ownership (`SafeHandle` vs transient) ·
  §A3 String marshalling (UTF-8, the shared mechanism) · §A4 Zero-copy — send
  (call-scoped pin; the async send pins until the handover) · §A5 Error model
  (the class of the error's id + preconditions) ·
  §A6 Callback marshalling (the `_cb` completions and the per-record `Callback_t`) ·
  §A7 Async completion (the future engines, `Completion`, the in-callback rules)

**Part B · Consumer** (end to end)
- §B1 Thread model · §B2 Handle ownership (owned container + borrowed view) ·
  §B3 String marshalling — receive path (length-delimited borrow) · §B4 Zero-copy
  — receive (borrow, copy-out) · §B5 Error model additions (wakeup, concurrent) ·
  §B6 Completion callbacks (the `_cb` completions, the listener and commit-callback registrations) · §B7 Async completion (the async consumer's drain thread)

**Part C · Admin**
- §C1 Drain thread, futures (eager `get_cb`, a SafeHandle per owned future) and teardown

This file (CLAUDE.md) never restates those; it references them by section.

---

## 6 · Adding & extending

### 6.1 The decision gate

```
Is the feature already exposed at the C ABI (src/ffi)?
        │
   yes ─┤→ MODE A · .NET-only    (NativeMethods decl + SafeHandle + wrapper)         → 6.2
        │
   no ──┘→ MODE B · Full-stack   (src/ffi → header → NativeMethods → managed API)    → 6.3
```

### 6.2 Mode A — .NET-only port

The `kafka_*` function already exists in the header:

1. **P/Invoke** — add the `[DllImport]` declaration to `NativeMethods` (ffi §0.1).
2. **Ownership** — a `SafeHandle` subclass for any new long-lived handle
   (ffi §A2/§B2); transient handles are read-and-freed, not wrapped.
3. **Managed API** — the Java-shaped method in the client class (`Producer.cs` /
   `Consumer.cs`); marshal strings/bytes (ffi §A3/§B3, §A4/§B4), map errors
   (ffi §A5/§B5), bridge async to `Task` (ffi §A7/§B7).
4. **Build & Test** — against `MockProducer` / `MockConsumer`, no broker (§7).

### 6.3 Mode B — full-stack port (the C-ABI-first loop)

The feature lives only in the Rust core. Walk all four layers, ABI first.

**Ownership split:** steps 1–4 (design + write the Rust ABI, regenerate) are a
**Rust-core task** — the shared C ABI is authored by the root `actor-executor`
and reviewed by `kafka-critic` against `rust/CLAUDE.md` (not the `dotnet-*`
personas; §8.1/§8.2). The `dotnet-actor` **depends on** them and owns **steps
5–7** (from the header down). The Manager sequences the handoff.

1. **Design the ABI surface** — opaque handles, transparent structs, functions
   (naming per "Naming across layers" below). *This is the real work.*
2. **Write `src/ffi/<area>.rs`** — the four ABI shapes (constructor / action /
   getter / destroy; canonical: `src/ffi/producer.rs`); `pub mod <area>;`.
3. **Make the types emit** — add zero-field opaque `*_t` structs to
   `cbindgen.toml` `[export].include`.
4. **Regenerate** — `make -C rust devel-build-all-features` (the library the
   tests link, §7.1); confirm the symbols land in
   `target/include/confluent_kafka_bindings.h`.
5. **Wrap in `NativeMethods`** — `[DllImport]` declarations + `SafeHandle`s.
6. **Expose the managed API** — the Java-shaped surface in a new class.
7. **Test & build** — Mock/parity tests → `dotnet build` → `dotnet test`.

**Naming across layers:** `kafka_<pkg-minus-clients>_<Type>_<method>` at the ABI;
C# casing above it (PascalCase methods with Java's exact names, getters included, ledger 365 —
no `Async` suffix; the async distinction is carried by the interface, §3/§4).

### 6.4 The consumer receive-path ownership decision (Mode A)

The consumer C ABI confirms the receive-path zero-copy contract
(`consumer-threading.md §27`): `ConsumerRecord_key` / `_value` / `_topic` return a
`(ptr, int32_t len)` pair that **borrows into the batch and is valid only until
`ConsumerRecords_destroy`**. The producer send path had no such problem (bytes go
*in*, a small handle comes back). So .NET must decide how to surface those
**borrowed slices**.

**The choice only affects the raw-byte surface.** For a *typed* consumer, the
`IDeserializer<T>` reads a transient `ReadOnlySpan<byte>` over the batch during the
poll loop and returns an **owned `T`** — nothing references the batch afterward, so
both options behave identically. A `string` / topic likewise **must** be copied (a
`string` can't borrow native UTF-8; ffi §A3/§B3). The two options diverge **only** when
the user wants the raw bytes themselves (`byte[]` / `ReadOnlyMemory<byte>`).

**Default — copy-out.** For the raw-byte surface, copy each key/value into an owned
managed array, then `ConsumerRecords_destroy`. It matches Java's owned
`ConsumerRecord` shape, is safe (no `IDisposable`, no use-after-free, async- and
thread-safe, no memory amplification), and costs one gen-0 array per raw record —
Java's own allocation behavior. **This is the default.**

**Keep-alive (zero-copy), through `BytesMemoryManager` only (M23/P7, ledger 535–537).** A deserializer that
takes the memory form (`IDeserializerWithReadOnlyMemory<T>`, `IAsyncDeserializerWithRetention<T>`) receives a
`ReadOnlyMemory<byte>` over the batch that it may keep or return. The memory's `BytesMemoryManager` references
a `SafeConsumerRecordsHandle`, so the batch lives as long as any such memory is reachable, and a `Pin` defers
the native destroy. Release is by the GC; `ConsumerRecords` is not `IDisposable`. A span taken from the memory
does not keep the batch alive: hold `using MemoryHandle pin = memory.Pin();` while reading it. A kept value
keeps its whole batch. Copy-out stays the default: a span deserializer and `ByteArrayDeserializer` are
unchanged, and a client with only span deserializers creates no handle and no manager. No other code may store
a `ReadOnlyMemory<byte>` over native batch memory.

---

## 7 · Build, test, verify

The build order, commands, running against a broker, and test conventions.

### 7.1 The build is a two-stage pipeline: Rust → .NET (firm)

The .NET binding cannot run until the Rust side has produced the native library:

```
make -C rust devel-build-all-features | build-cdylib      (build-rust)
   └─ target/<profile>/{lib}confluent_kafka.{so,dylib,dll}  ← the binding P/Invokes this
                    │  (must exist first)
                    ▼
dotnet build   (an MSBuild step copies the native into $(OutDir))  (build-dotnet)
```

Never build .NET before Rust — the native won't exist. `<profile>` is
`Confluent.Kafka.csproj`'s `CargoProfileDir`: `debug` for the Debug configuration
(the debug all-features library the tests link), `release-cdylib` for Release (the
library as the package ships it: the platform's certificate verifier as the
default trust store, no Mozilla root bundle). `-p:CargoProfileDir=<dir>` overrides
it, as `dotnet/Makefile` does for every test target.

### 7.2 Commands (intended)

| Goal | Command |
|---|---|
| Build the native | `make -C rust devel-build-all-features` (Debug) / `make -C rust build-cdylib` (Release) |
| Build the binding | `dotnet build` (copies the native to output) |
| Unit tests (**no broker**) | `dotnet test` (`MockProducer` / `MockConsumer`) |
| Unit-test coverage | `make coverage-dotnet` (repository root; report in `dotnet/artifacts/coverage/report`) |
| Rust tests | `cargo test` |
| Format / lint (Rust) | `cargo xtask format` / `cargo xtask lint` |
| Format (C#) | `dotnet format` |

**C# style** — code follows the dotnet/runtime coding style, pinned in a
checked-in `.editorconfig` (`_camelCase`/`s_` fields, PascalCase, Java's names for
the constants and enum members of §3's idiom map (ledger 285), Allman braces,
`System.*` usings first, `I`-prefix per CA1715) and enforced by `dotnet format` +
`<EnforceCodeStyleInBuild>` analyzers. This is code hygiene only — it does not
touch the public Java shape (§3/§4).

### 7.3 Running against a broker

- **No broker** — `MockProducer` / `MockConsumer` (unit tests; also how to iterate without infra).
- **Your own local broker** — `bootstrap.servers` is just a config key.
- **Integration** — a cluster of the Kafka test server (`tools/kafka-test-server`, needs a JDK,
  no Docker), which the fixture starts, or the server `KAFKA_TEST_SERVER_ADDRESS` names.

### 7.4 Test conventions
- Unit tests hold a `MockProducer` / `MockConsumer` (manual-drive via
  `CompleteNext` / `ErrorNext(Exception)` and `AddRecord` /
  `SetPollException(KafkaException)`, decision 15), and wait on the returned future or `Task`
  with a timeout — the timeout doubles as the **completion / deadlock regression guard**
  (the drain thread's join; a callback that never reports)
- **TFM-matrix smoke test**: the binding loads and a `MockProducer` / `MockConsumer`
  round-trip on **net462** and **net10.0**, and on net10.0 against the **netstandard2.0** build a
  .NET 8 application loads (`Confluent.Kafka.UnitTests.NetStandard`, ledger 649);
  `TfmSentinelTests.LibraryBuild_IsTheOneThisRunTests` checks which library build each run loads
- Parity obligations (`definition-of-done.md §3`): mirror the Java/Rust tests,
  **assert error-message content**, and add a per-record **allocation-budget**
  test — on the **send path** (producer) and, for the consumer, on the
  **receive path** (`consumer-threading.md §27`; the copy-out budget).

### 7.5 Definition of done

A port is not done until it builds on the TFM matrix, unit tests pass against
`MockProducer` / `MockConsumer`, lint/format are clean, and the `ffi-marshalling.md` anti-patterns
are satisfied (`definition-of-done.md`).

The gate is `make verify-dotnet`, run from the repository root. It runs format, the unit tests, the
broker-backed integration tests and the soak tests on net10.0 (the unit tests also against the netstandard2.0 build), the `__grpc_dotnet` and `__grpc_dotnet_async`
multilanguage arms with the .NET gRPC server as a native process, the admin examples against a
broker, and the perf stage. CI runs it on Linux as three jobs, `make -C dotnet verify-except-grpc-arm` the plaintext gRPC arm `make -C dotnet test-integration`
and the admin examples `make -C dotnet test-examples-integration-dotnet`, and runs the arms again over
SSL, over SASL_SSL and against the Native AOT server (`test-integration-aot`). On macOS, CI runs
`make -C dotnet test-dotnet-macos` (the unit and soak tests, without the integration tests, as Python's
macOS job runs `test-unit` only), the plaintext gRPC arm and the Native AOT one, with no perf stage. On
Windows, `.semaphore/verify-dotnet-windows.ps1` runs one suite per job: on x64 the unit tests of each
library build, the Native AOT check, the integration tests and the plaintext gRPC arm, and on x86 the
unit tests only. The arms skip no test. The gRPC server's own unit tests are a local
gate, outside CI: `make -C dotnet test-grpc-server-dotnet`. A separate Linux job,
`coverage-dotnet (Linux amd64)`, runs `make coverage-dotnet` and keeps the unit tests' coverage
report as the workflow artifact `coverage/dotnet.tar.gz`; it reports only and fails on no coverage level.

### 7.6 The gRPC test server (`grpc-server/`)

The multilanguage harness (`rust/tests/integration.rs`) reaches the binding through
`grpc-server/`, on the protos in `rust/multilanguage-test-server/proto/`. The server is a
translation of Python's:
- the sync servicers translate `python/grpc_server.py` over the sync clients;
- the async servicers translate `python/grpc_server_async.py` over the async clients;
- `Translate` and `TranslateAdmin` translate `python/grpc_translate.py`.

The server calls only the public API and adds no Kafka behaviour (`bindings.md` §1.2), with one
exception: it reads an error's internal id (`Code`, and the generated type → id lookup for the
classes outside `KafkaException`), as Python's server reads `_ffi_id`. The library grants
`InternalsVisibleTo` to the assemblies `Confluent.Kafka.GrpcServer`, `SoakClient` and
`SoakClient.Tests` for it (the soak client's code tables read the id as Python's soak does),
beside the unit-test assemblies.

**Errors.** A proto `KafkaError`'s `code` is the FFI code (`kafka_common_Error_e`). The code
alone names the error's class (`producer_service.proto`, `KafkaError`). Every exception crosses
through `Translate.ToProto`, as every Python error crosses through `_kafka_error_to_proto`:
- A class with an id is sent with its id and its `Message`, as Python's server sends `_ffi_id`:
  a `KafkaException` its `Code`; a Java-named class (§3, the `KafkaException` hierarchy row) or
  `CorrelationIdMismatchException` the id the lookup gives it. So -2 (the owner check's
  `ConcurrentModificationException` included), -3, -4 (a closed client included), -5, -24 and
  -31 go out as Python sends them.
- An `ArgumentException` that is neither a Java-named class nor an `ArgumentNullException` (a
  .NET-only precondition, ffi §A5) is sent as -3. The text is the message the binding gave it,
  without what .NET appends to it: an `ArgumentException`'s " (Parameter '…')" and an
  `ArgumentOutOfRangeException`'s "Actual value was …" line. So the text is Python's, which sends
  Java's message alone.
- In the consumer handlers and the producer handlers other than `CreateProducer` and `Send`, only
  an exception with an FFI id, or an `ArgumentException` sent as -3, is a reply's error; any other
  exception fails the call, as Python's `_binding_error` does. Elsewhere, any other exception is
  sent as -4 with the message "dotnet server: <Type>: <message>". This is
  Python's fallback for a class with no FFI id, `TypeError` and `RuntimeError` included: an
  `ArgumentNullException`, a plain `InvalidOperationException` (an admin result's invariant error,
  ffi §A5), a plain `NotSupportedException` or `System.TimeoutException`, and the Java-named classes with no id
  (`NoSuchElementException`, `IndexOutOfBoundsException`, `ExecutionException`).
- A request the server cannot translate is sent as -3 (`TranslateAdmin.RequestError`, Python's
  `AdminRequestError`).
- A client constructor's rejection that is not a `KafkaException` is sent as -3
  (`TranslateAdmin.ConstructorError`, Python's `_admin_constructor_error`).
- An unknown client id is sent as -4.

The chaos events use the same helper.

**Per-key results** (`admin_service.proto`, the per-key result envelope). Each per-key future
is resolved on its own, as Python's `_collect` and `_per_key` do:
- Whatever exception the future fails with is that key's entry `error`, translated as above, and
  the other keys keep their outcomes.
- A value-level error is kept per key the same way. `CreateTopicsResult`'s `TopicId`,
  `NumPartitions`, `ReplicationFactor` and `Config` failing give the `TopicMetadataAndConfig`
  error.
- A failure that chooses another path also works with any exception type. The one such path is
  the SCRAM `All()` fallback.

The top-level `error` carries only a failure that comes before any per-key future exists: the RPC
method throwing, an unknown `admin_id`, or a request the server cannot translate. When it is
set, `entries` is empty.

Tests (`GrpcServer.UnitTests`):
- A mock RPC with a per-key future that fails with `UnsupportedOperationException` returns that
  key's -31 entry and the other keys' values: `DescribeConfigs` on a `BROKER_LOGGER` and a `TOPIC`
  resource.
- A mock RPC that Java's mock does not implement returns a -31 entry with "Not implemented yet"
  for each key and no top-level error: the core mock fails each key's future at `Get()` (ledger
  173, -31 since ledger 206), where Python's mock throws at the call and its server sends the
  top-level -31 with no entries (`test_grpc_admin_translate.py`'s
  `test_whole_call_failure_is_the_top_level_error`), a recorded difference (ledger 214).

---

## 8 · Governance & review

Who builds and reviews this binding. The *process* is inherited from root
`agent-roles.md`; the personas add .NET review expertise. The review *criteria*
live in `ffi-marshalling.md` (anti-patterns) and §7 (verify) — this section
points at them.

### 8.1 Personas

- **`dotnet-actor`** and **`dotnet-critic`** (`.claude/agents/dotnet-*.md`)
  inherit the Actor / Critic roles and the `COMMENTS.<N>.md` loop from
  `agent-roles.md`. The Manager is the root `project-manager` (coordination is
  client-agnostic).
- They are needed because the root `actor-executor` / `kafka-critic` are
  Rust-translation-shaped and don't know P/Invoke / .NET interop.
- **Scope — the C# side, header-down.** The `dotnet-actor` builds only C# (from
  the generated header down) and **does not author Rust**; the `dotnet-critic`
  reviews only C#. When a feature needs a new ABI function (Mode B, §6.3
  steps 1–4), that's a Rust-core dependency on the root `actor-executor` /
  `kafka-critic`, not the `dotnet-*` personas.

### 8.2 Review ground truth (firm)

Review a change against the **C ABI header** (`confluent_kafka_bindings.h`) and the **Kafka
Java public API shape** — **not** Rust internals, and **not** Java implementation
logic (`dotnet/.claude/rules/bindings.md §2`).

### 8.3 The Critic's lens (.NET-specific)

`SafeHandle` / `Dispose` correctness · handle leak / double-free / use-after-free ·
byte pinning & buffer lifetime · `MarshalAs(I1)` for `bool` · UTF-8 (no `LPStr`) ·
no managed exception through a callback · `RunContinuationsAsynchronously` on the
completion (the drain thread) · every error the class of its id, and a binding-made one the class the core gives the same condition (ffi §A5), vs the .NET-only precondition exceptions · **shape, not
logic**. The concrete checklist is the **Anti-patterns** blocks in
`ffi-marshalling.md` and the decision tables in §3/§4.

### 8.4 Mechanics

- Review comments: `bindings/dotnet/COMMENTS.<N>.md`; resolved →
  `COMMENTS.DONE.<N>.md`. **Both are local working files — neither is committed at
  the binding root.** The single tracked record is the Manager's archived copy at
  `design/history/<Milestone>/<Phase>/COMMENTS.DONE.<N>.md` (below). This matches
  the repo-root Rust convention, where every closed record lives only under
  `design/history/`. Committing the binding-root `COMMENTS.DONE.<N>.md` duplicates
  an immutable archive with a *mutable* file that the next phase reusing the same
  `<N>` will overwrite. Note `COMMENTS.<N>.md` is already covered by the root
  `.gitignore` (`COMMENTS\.[0-9]*\.md`) but `COMMENTS.DONE.<N>.md` is **not**, so
  keeping it out of commits is a discipline, not a mechanism — never `git add` it.
- Agent memory: `bindings/dotnet/.claude/agent-memory/<persona>/`.
- Plans & design docs: `bindings/dotnet/design/` — the **binding-local** mirror
  of the repo-root `design/` (do NOT put .NET plans in the root `design/`, which
  is Rust-core-only). Living status/structure/design go in `design/current/`; the
  Manager saves each **approved plan** and a copy of the closed
  `COMMENTS.DONE.<N>.md` under `design/history/<Milestone>/<Phase>/` (per the
  root `project-manager` mechanics). The binding keeps **its own** milestone /
  phase numbering, independent of the root `design/`. Split of duties: `PLAN.md`
  is the forward-looking plan (scope / deliverables / decisions), while
  `COMMENTS.DONE.<N>.md` records decisions and deviations made *during*
  execution. Never commit `.DS_Store` here.
- ⚠ **Nested-agent discovery does NOT work** — the harness does **not**
  auto-register `bindings/dotnet/.claude/agents/*.md`, so the personas are not
  invocable from where they live. To use them, **copy both persona files to the
  repo-root `.claude/agents/`** (or invoke with the persona files loaded
  explicitly); without that copy nothing in §8.1–§8.3 is reachable. The root copy
  is a snapshot, not a link — **re-copy after editing a persona**, and treat the
  binding-local file as the one you edit.
- **Persona tracking policy — two locations, opposite rules:**
  - `bindings/dotnet/.claude/agents/dotnet-{actor,critic}.md` — the
    **binding-local** personas and the **source of truth**. **Intentionally
    tracked**: keep them as-is, do **NOT** untrack them.
  - repo-root `.claude/agents/dotnet-{actor,critic}.md` — the **discovery
    copies** created by the workaround above. These must **NEVER** be committed:
    keep them untracked, never `git add` them, and never let them appear in a
    commit or PR diff.
