# Current Design

This document describes the architecture of the Confluent Kafka Rust client as
it stands. The dated, step-by-step record of how it got here lives in
`design/history/`. What is done and what is not is tracked in
[status.md](status.md).

**Last verified against the tree:** 2026-09-27
**Coverage:** Producer (including idempotence and transactions), Consumer
(KIP-848) and AdminClient are all translated. The C FFI and the Python bindings
cover all three: the `confluent_kafka` Python package covers the producer, the
consumer and the admin client (`confluent_kafka.admin`).

> **Paths:** the repository has three top-level directories, `rust/`, `python/`
> and `c/` (see [structure.md](structure.md#top-level)). Paths in this document
> such as `src/…`, `tests/…`, `generator/…`, `xtask/…`,
> `multilanguage-test-server/` and `consumer-perf/` are relative to `rust/`.
> Run `cargo` commands from there. Binding paths are given from the repository
> root. Line-number citations are as of the "last verified" date above, except
> where a section gives its own date.

---

## Overview

A Rust Kafka client translated from the Java Kafka client (Apache Kafka 4.3.1).
It keeps the Java architecture and logical structure and adapts them to Rust
idioms. All I/O is async and runs on Tokio.

**Crate stats:** 1040 source files under `src/`, ~375,000 lines.
- Per area (files / lines): `common` 467 / 102.5k, `consumer` 83 / 82.6k,
  `producer` 31 / 53.7k, `admin` 162 / 45.0k, `ffi` 265 / 73.1k, plus 25
  crate-root files.
- **4211 lib tests** (`cargo test --lib -- --list`), or 4464 with
  `--features ffi`.
- 109 `#[tokio::test]`s across 27 feature-gated integration files. The
  multilanguage test macros generate further cases.

> **Diagrams:** every image lives in `img/`. Each `![...](img/*.svg)` below is
> rendered from the `.d2` file of the same name beside it. The `.d2` is the
> source of truth, so never hand-edit an `.svg`.

![Component & ownership structure](img/component-ownership.svg)

*Takeaway: there are three independent clients. Each owns exactly one
background task and one `NetworkClient`. The app side talks to its background
task through channels plus a wakeup `Notify`, never by sharing a lock.*

---

## Layered Architecture

![Layered architecture](img/network-stack.svg)

*Takeaway: each layer depends only on the one below it, so a change to the
transport never reaches the request/response types. The `generator/` crate is
the one input from outside the stack; it emits `Message` impls into the
protocol layer at build time.*

> **Path note:** the client layer has no `src/clients/` directory. CLAUDE.md
> §2 forbids `clients` in a folder name, so `kafka_client.rs`,
> `network_client.rs`, `metadata.rs`, `api_versions.rs`,
> `in_flight_requests.rs`, `cluster_connection_states.rs` and the rest live
> flat at the crate root. They are private modules (`mod`, `src/lib.rs:28-57`),
> and their types are re-exported only as `pub(crate) use`. Any
> `src/clients/...` path elsewhere in this directory should be read as
> `src/...`.

Above this stack sit the three client modules, `src/producer/`,
`src/consumer/` and `src/admin/`. Each has its own background task (see
[Client Modules](#client-modules) below).

---

## Network Stack

### TransportLayer trait (`common/network/transport_layer.rs`)

The core abstraction that bridges Java NIO and Tokio async I/O. It is an
object-safe trait (`transport_layer.rs:99`), used as `Box<dyn TransportLayer>`
for runtime dispatch.

**Key methods:** `read`, `try_read`, `try_read_append`, `write`,
`write_vectored`, `try_write_vectored`, `handshake`, `finish_connect`,
`disconnect`, `close`

**Implementations:**
- `PlaintextTransportLayer`: wraps `tokio::net::TcpStream`.
- `SslTransportLayer`: wraps `tokio_rustls::TlsStream<TcpStream>`. Its state
  machine runs Handshaking -> Ready -> Closed.

### Selector (`common/network/selector.rs`)

Multiplexes I/O across multiple `KafkaChannel` instances and implements the
`Selectable` trait. The struct is at `selector.rs:194`.

**NIO to Tokio mapping:**
- Java `SelectionKey`: eliminated. Channels are keyed by `Arc<str>` ID in an
  `FxHashMap`.
- Java `selectedKeys()`: replaced by a shared **fired queue**
  (`ready_queue: Arc<ReadyQueue>`, `selector.rs:262`). Per-channel
  `ChannelWaker`s push into it when the tokio reactor fires them.
- Wakeup: a `tokio::sync::Notify`.
- Idle timeout: `IdleExpiryManager`.

**Poll cycle (readiness-driven, not a full sweep; `async fn poll`,
`selector.rs:1301`):**
1. The WAIT future drains the fired queue. It translates `(token, is_write)`
   pairs back to channel ids through `token_to_id` (`selector.rs:272`).
2. Pass 1 processes only the *ready* ids, plus channels with buffered reads
   and channels that connected immediately. It does not issue a `recv` syscall
   on every registered channel.
3. A readable channel is drained in a **tight `try_read` loop** until the
   socket is empty (`selector.rs:791-806`). Without the loop it would read one
   chunk per async round-trip.
4. `interest_dirty` (`selector.rs:281`) forces a re-arm for any channel whose
   interest may have been switched on since it was last armed. A missed arm is
   a data-stall bug, so the rule is "when in doubt, mark dirty".
5. The poll returns completed sends and receives and the disconnected
   channels.

![Selector poll cycle](img/selector-poll-cycle.svg)

*Takeaway: the poll touches only the channels the tokio reactor fired. A wakeup
returns the WAIT future without losing state: the scratch sets are struct
fields, not future-locals, so a cancelled WAIT costs nothing.*

`FxHashMap`/`FxHashSet` (not SipHash) are used for the per-poll channel maps.
The keys are internal connection ids, and hashing them showed up as ~10% of CPU
in a TLS profile (`selector.rs:203-209`). The raw flat profile behind that
measurement is no longer kept here. The `selector.rs` comment records the
figure it produced.

> The `Selector` doc comment's own "Key adaptations" summary
> (`selector.rs:188-192`) still says *"NIO `Selector.select()` → sequential
> try_read/try_write + tokio timeout"* and *"Metrics deferred (no-op stubs)"*.
> That describes a sweep-every-channel design that no longer exists. The
> struct's fields and the poll body implement the readiness-driven design
> described above. The comment is stale, not the code.

### KafkaChannel (`common/network/kafka_channel.rs`)

A per-connection state machine that combines transport, authentication and I/O
buffers.

**Contains:**
- `Box<dyn TransportLayer>`: the underlying transport.
- `Box<dyn Authenticator>`: the authentication handler.
- `Option<NetworkSend>` / `Option<NetworkReceive>`: the I/O buffers.
- `ChannelState` (`channel_state.rs:96`): a struct holding the `State`, an
  optional error and the remote address.
  - The lifecycle enum it carries is `State` (`channel_state.rs:49`):
    `NotConnected`, `Authenticate`, `Ready`, `Expired`, `FailedSend`,
    `AuthenticationFailed`, `LocalClose`.
  - The file also exposes the `NOT_CONNECTED` / `AUTHENTICATE` / `READY` /
    `EXPIRED` consts that Java has as static fields
    (`channel_state.rs:120-128`).
- `ChannelMuteState`: read muting for backpressure.

### ChannelBuilder trait (`common/network/channel_builder.rs`)

A factory that creates `KafkaChannel` instances from a `TcpStream`.

**Implementations:**
- `PlaintextChannelBuilder`: creates plaintext channels.
- `SslChannelBuilder`: creates SSL/TLS channels with rustls.
- `SaslChannelBuilder`: creates SASL-authenticated channels (SASL_PLAINTEXT,
  SASL_SSL).

**Factory:**
- `ChannelBuilders::client_channel_builder()` (`channel_builders.rs:68`)
  dispatches on `SecurityProtocol` to create the right builder. All three
  clients call it (see [Security](#security)).

### Network I/O Primitives

- `Send` trait (`send.rs:35`): async send. Its implementation is
  `ByteBufferSend`. Java's name is kept, so inside the crate it shadows
  `std::marker::Send` only where it is imported by name.
- `Receive` trait (`receive.rs:34`): async receive. Its implementation is
  `NetworkReceive`.
- `NetworkSend` (`network_send.rs`): wraps a `Send` with a destination ID.
- `NetworkReceive` (`network_receive.rs`): a size-delimited receive (4-byte
  header plus payload).

---

## Protocol Framework

### Serialization Traits (`common/protocol/`)

- `Readable`: deserializes Kafka types from byte streams.
- `Writable`: serializes Kafka types to byte streams.
- `ByteBufferAccessor`: a concrete impl of both traits over `&mut [u8]`.
- `Message`: versioned serialization, with `size()`, `add_size()`, `write()`
  and `read()`.
- `ApiMessage`: extends Message with `api_key()`.

Serialization takes two passes: calculate the size first, then serialize.

### Wire Format

- Big-endian for all multi-byte integers
- Varint/varlong: Protocol Buffers unsigned and zig-zag signed encoding
- Strings: i16 length prefix (standard) or varint(len+1) (flexible)
- Bytes: i32 length prefix (standard) or varint(len+1) (flexible)
- Arrays: i32 length prefix (standard) or varint(len+1) (flexible)
- Tagged fields at end of struct in flexible versions

Flexibility is decided **per field**, not per message. The generator calls
`field_flexible_versions(field, msg_flex)`, so overrides such as
`RequestHeader`'s `ClientId` (`"none"`, always length-prefixed) encode
correctly (CLAUDE.md §2).

---

## Request/Response Framework (`common/requests/`)

The whole module is crate-private (`pub(crate) mod requests`,
`common/mod.rs:59`), because Java's `org.apache.kafka.common.requests` is not
public API.

### RequestBuilder trait (`abstract_request.rs`)

Constructs requests at a specific API version. It replaces Java's
`AbstractRequest.Builder`.

Methods: `api_key()`, `oldest_allowed_version()`, `latest_allowed_version()`,
`build()`, `build_version()` (`abstract_request.rs:145-169`).

### Dispatch Enums

`AbstractRequest` (`abstract_request.rs:182`) and `ConcreteResponse`
(`abstract_response.rs:122`) are **enums** with one variant per API. Adding an
RPC means wiring every `match` arm: `version`, `api_key`, `to_send`,
`serialize_with_header`, `serialize`, `get_error_response` and `parse_*`.

**52 variants** are wired today in each enum:

| Group | Variants |
|-------|----------|
| Core | ApiVersions, Metadata, Produce, Fetch |
| Security | SaslHandshake, SaslAuthenticate |
| Coordination | FindCoordinator, ConsumerGroupHeartbeat, LeaveGroup |
| Groups | ListGroups, DescribeGroups, ConsumerGroupDescribe, DeleteGroups |
| Offsets | ListOffsets, OffsetsForLeaderEpoch, OffsetCommit, OffsetFetch, OffsetDelete |
| Topics | CreateTopics, DeleteTopics, CreatePartitions, DeleteRecords |
| Configs | DescribeConfigs, IncrementalAlterConfigs, ListConfigResources |
| Cluster | DescribeCluster, DescribeLogDirs, AlterReplicaLogDirs, ElectLeaders, AlterPartitionReassignments, ListPartitionReassignments, UpdateFeatures |
| ACLs / quotas | DescribeAcls, CreateAcls, DeleteAcls, DescribeClientQuotas, AlterClientQuotas |
| Credentials | DescribeUserScramCredentials, AlterUserScramCredentials, Create/Renew/Expire/DescribeDelegationToken |
| Transactions | InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn, EndTxn, TxnOffsetCommit, WriteTxnMarkers, DescribeProducers, DescribeTransactions, ListTransactions |

The variant list is exactly the set of RPCs that can be sent. Anything missing
from it cannot be sent, however complete its generated message type is.
`ListOffsets` is shared: the consumer's wrapper also backs the admin
`list_offsets`, so no second wire type was added.

### Supporting Types

- `RequestHeader` / `ResponseHeader`: Kafka frame headers.
- `SendBuilder`: constructs a `NetworkSend` from header plus body (zero-copy).

---

## Client Layer (`src/*.rs`)

### KafkaClient trait (`kafka_client.rs`)

Defines the client interface (`kafka_client.rs:39`): `is_ready`, `ready`,
`send`, `poll`, `disconnect`, `least_loaded_node`, `in_flight_request_count`,
`wakeup_handle`, `wakeup_notify` and more. `wakeup_handle()` (`:233`) returns
the selector's `Arc<Notify>`. Every background task is interrupted through it,
so an in-flight poll is never cancelled.

### NetworkClient<S: Selectable, H: HostResolver> (`network_client.rs`)

The core async client implementation (`network_client.rs:88`). It is generic
over `Selectable`, so tests can inject a `MockSelector`, and over
`HostResolver`, whose default is `default_host_resolver.rs`. Its module is
private (`lib.rs:54`), and the type is re-exported only as `pub(crate)`.

**Manages:**
- `InFlightRequests`: the per-destination request queue.
- `ClusterConnectionStates<H>`: the connection state machine with exponential
  backoff.
- `ApiVersions`: the cached per-node API version registry.
- Metadata updates and recovery.

### Connection State Machine

![Connection state machine](img/connection-lifecycle.svg)

*Takeaway: a node is marked `Connecting` before its socket exists, so dropping
the network-poll future strands it. That is why no background task races its
poll in a `select!`.*

`ConnectionState` (`src/connection_state.rs:30-35`) has five states. The
transitions are the `ClusterConnectionStates` methods of the same names, and
each one carries the exponential-backoff bookkeeping:
- `connecting` (`cluster_connection_states.rs:175`)
- `checking_api_versions` (`:286`)
- `ready` (`:298`)
- `authentication_failed` (`:321`)
- `disconnected` (`:229`)

`initiate_connect` marks a node `Connecting` (`network_client.rs:498`)
**before** it awaits `current_address()` (`:499`) and `selector.connect()`. So
the poll that drives it is *not* cancellation-safe; see the note under
[Consumer](#consumer-srcconsumer).

### Request/Response Flow

1. `NetworkClient::send(ClientRequest)` queues the request.
2. `RequestBuilder::build_version()` produces an `AbstractRequest`.
3. `Message::write()` produces the bytes. They are wrapped in `SendBuilder`,
   then `ByteBufferSend`, then `NetworkSend`.
4. `Selector::poll()` drives the I/O through `KafkaChannel` and
   `TransportLayer`.
5. The response travels `TransportLayer::read()` -> `NetworkReceive` ->
   `Message::read()` -> `ClientResponse`.
6. The `RequestCompletionHandler` callback is invoked.

### Supporting Types

- `ClientRequest` / `ClientResponse`: request/response wrappers with metadata.
- `RequestCompletionHandler`: `Box<dyn FnOnce(&mut ClientResponse) + Send>`
  (`lib.rs:74`).
- `Metadata`: a thread-safe metadata cache with epoch tracking.
- `MetadataSnapshot`: an immutable cluster metadata snapshot.
- `NodeApiVersions`: per-node API version tracking.

---

## Client Modules

### Producer (`src/producer/`)

`Producer<K, V>` (`producer/producer.rs:45`) declares twelve methods:
- `init_transactions`, `begin_transaction`, `send_offsets_to_transaction`,
  `commit_transaction`, `abort_transaction`
- `send`, `send_with_callback`, `flush`, `partitions_for`, `metrics`
- `close`, `close_with_timeout`

`begin_transaction` and `metrics` are sync. The others return
`impl Future<Output = …> + Send`. `KafkaProducer<K, V>` (struct at
`kafka_producer.rs:109`, impl at `:2491`) and `MockProducer<K, V>` (struct
`mock_producer.rs:183`, impl `:999`) implement it.

Unlike `Consumer` and `Admin`, this trait does **not** use `#[async_trait]`,
because `send` is on the hot path and a boxed future per record is what
CLAUDE.md §13 rules out. The cost is that `Producer` is not dyn-compatible.
CLAUDE.md §3 asks for a dyn companion in that case, and `DynProducer`
(`dyn_producer.rs:79`) is it:
- It is sealed.
- It is blanket-implemented for every `Producer` (`:199`).
- It boxes the futures.
- `impl Producer for dyn DynProducer` (`:300`) lets a `Box<dyn DynProducer>`
  be used wherever a `Producer` is expected.

Only code that asks for dynamic dispatch pays the allocation.

![Producer send path](img/producer-send-path.svg)

*Takeaway: `send()` never touches the network. It appends into the
`RecordAccumulator` and returns a future. The `Sender` task does all the I/O
and completes the future later.*

The app-side path is:
1. `do_send` (`kafka_producer.rs:1670`)
2. `wait_on_metadata(max_block_ms)`
3. serialize key and value
4. `compute_partition` (`:2275`)
5. `ensure_valid_record_size` (`:2212`)
6. `accumulator.append(...)` (`:1859`)

How the partition is chosen:
- An explicit partition wins.
- Otherwise a present, non-ignored key is hashed through
  `BuiltInPartitioner::partition_for_key` by the configured `KeyHasher`. The
  default is CRC-32, for co-partitioning parity with librdkafka's
  `consistent_random`. Murmur2 gives exact Java parity. `partitioner.type`
  selects between them.
- Failing both, `UNKNOWN_PARTITION` defers to the sticky partitioner.

The Sender is woken only when the append filled a batch or started a new one
(`kafka_producer.rs:1948-1955`), matching Java.

> The rationale for the CRC-32 default used to be written up in
> `design/current/partitioner.md`. **That file no longer exists**: it was
> deleted in commit `eff912f5` and survives in git history. The code still
> cites it at `producer_config.rs:213`, as do
> `python/test/performance/partitioner.py:10` and
> `producer_performance_test.py:514`. Those references now dangle; see
> [status.md](status.md).

The `Sender<C>` task (`internals/sender.rs:416`) loops `run()` (`:915`) →
`run_once()` (`:1118`). Each iteration:
1. For a transactional producer only, `run_transaction_phase()` (`:1347`). It
   drives `maybe_send_and_poll_transactional_request` (`:1519`), and it may
   send one transactional request and return early.
2. `send_producer_data(now)` (`:1918`) drains the accumulator and builds one
   `ProduceRequest` per ready node in `send_produce_requests` (`:2688`).
3. `poll_and_dispatch` runs `client.poll(...)` and hands the responses to
   `handle_client_responses` (`:1212`).

On shutdown the Sender keeps looping while the accumulator has undrained
batches or requests are in flight. A transactional producer with an open
transaction aborts it first, and a forced close aborts the incomplete batches.

Rust closures cannot capture `&mut self`. So Java's `RequestCompletionHandler` →
`handleProduceResponse` callback becomes code that processes the responses
`poll()` returns. It then applies the per-batch outcome afterwards, as a
`BatchAction` of `Done`, `Reenqueue` or `SplitAndReenqueue` (`sender.rs:108`).

**Idempotence and transactions.** `TransactionManager`
(`internals/transaction_manager.rs`) is shared three ways — by `KafkaProducer`,
`Sender` and `RecordAccumulator` (`record_accumulator.rs:314`) — as
`Arc<Mutex<TransactionManager>>` (`sender.rs:462`).

Not everything sits behind that lock:
- The fields Java confines to the Sender thread stay plain fields on the
  `Sender`. These are the coordinator nodes (`sender.rs:531`) and the
  in-flight correlation id (`:540`).
- The pending transactional request queue has its own
  `Arc<Mutex<PendingRequests>>` (`sender.rs:523`). `KafkaProducer` enqueues
  into it.

Every path takes the locks in the same order: partition deque →
`pending_requests` → manager. No guard is held across an `.await`.

An invalid state transition either returns an error or poisons the manager
into `FATAL_ERROR`. Java decides which by inspecting the current thread. Here
the decision is carried by an explicit `Caller { App, Sender }` argument
(`transaction_manager.rs:362`). `producer-transactions.md` holds the full set
of rules.

![Producer transaction locks](img/producer-txn-locks.svg)

*Takeaway: one lock, shared three ways, always taken after the deque and the
pending-request queue. The fields Java confines to the Sender thread never
enter it.*

### Consumer (`src/consumer/`)

`Consumer<K, V>` (`src/consumer/mod.rs`) is a trait with 47 methods. The 38
async ones are the ones that block in Java; they return `impl Future + Send`,
as `Producer`'s do, so static dispatch involves no boxed future. The nine sync
ones are `assignment`, `subscription`, `paused`, `group_metadata`,
`client_id`, `current_lag`, `metrics`, `wakeup` and `handle`. Returning
`impl Future` makes the trait not dyn-compatible, so the sealed
`DynConsumer<K, V>` (`dyn_consumer.rs`) is blanket-implemented for every
`Consumer` and boxes each future, for code that holds several implementations
behind one type; `dyn DynConsumer<K, V>` implements `Consumer` in turn.

`KafkaConsumer<K, V>` (`kafka_consumer.rs`) is the public consumer type, built
with `KafkaConsumer::new(config, key_deserializer, value_deserializer)`. As in
Java, it holds a delegate and forwards every `Consumer` method to it. The
implementations are:
- `KafkaConsumer<K, V>`, whose delegate is `AsyncKafkaConsumer<K, V>`; that
  type is crate-private (`mod.rs`) and reachable only through
  `KafkaConsumer`.
- `MockConsumer<K, V>`.

A compile-time guard on this shape lives at
`tests/consumer/trait_surface_check.rs`.

Only the KIP-848 group protocol is translated. The factory rejects
`group.protocol=classic` with a `local_unsupported_operation` error rather than
silently degrading. The client-side assignors (`RangeAssignor`,
`StickyAssignor`, …) have no Rust counterpart because KIP-848 assigns
server-side (`consumer-threading.md` §20). Two pieces of the classic protocol
*are* present, because the admin group-describe path needs them:
`ConsumerProtocol` (`internals/consumer_protocol.rs`) and the `Assignment` /
`Subscription` data holders (`consumer_partition_assignor.rs`).

![Consumer background-task loop](img/consumer-bg-loop.svg)

*Takeaway: one `run_once()` iteration walks the phases of Java's `runOnce()`
in order. Phase 4, the network poll, runs to completion; it is never raced in
a `select!`.*

`run_once` is at `consumer_network_thread.rs:343`. Its phase labels are the
ones the code itself uses, and they follow Java's
`ConsumerNetworkThread.runOnce()`.

There is no phase 3. Java visits the membership manager inside its `entries()`
walk. Rust's `entries()` (`request_managers.rs:211`) skips the three
`Arc`-shared managers (coordinator, commit, membership), because a
`&mut dyn RequestManager` cannot be produced from a shared `Arc`. Their side
effects are supplied explicitly instead, at phases 2, 2.4, 2.5 and 2.6
(`consumer_network_thread.rs:374-564`).

The order matches Java's: coordinator → commit → heartbeat → *reconcile* →
offsets → topic_metadata → fetch. Because `reconcile` sits in the middle,
`offsets.poll()` and `fetch.poll()` see the post-reconcile subscription state
within the same iteration.

**Phase 4 is a plain `.await`, deliberately.** Suppose a `tokio::select!`
raced the poll against a wakeup token and an application-event `Notify`:
1. The losing poll is cancelled in the middle of `initiate_connect`.
2. That leaves a node marked `Connecting` with no socket.
3. The node stays stuck until the ~10 s connection-setup timeout, which
   stalls group joins intermittently and indefinitely.

So wakeups go to the selector's own `Arc<Notify>`
(`KafkaClient::wakeup_handle()`), and the poll returns at a safe boundary
instead of being dropped. `notify_one()` stores a permit, so a poke that lands
between the top-of-loop drain and the await still returns the poll immediately.
The phase runs from `consumer_network_thread.rs:565`, with the poll itself at
`:602`.

> The root-cause analysis behind that rule was written up in
> `design/current/consumer-join-stall-rootcause.md`. **That file no longer
> exists.** Its content is in git history, and the fix is commit `9966df19`.
> Its conclusion is preserved in `consumer-threading.md` §10: *the network
> poll performs side-effecting connection setup before an `await`, so it must
> never be a `select!` loser*. That rule file still cites the deleted
> document, as do several source comments; [status.md](status.md) lists them.

> The module docstring at `consumer_network_thread.rs:42-45` still describes
> phase 4 as *"wrapped in `tokio::select!` against the current wakeup token
> and the shutdown signal"*. That is the shape that caused the stall. The body
> at line 602 is authoritative.

![Consumer event model](img/consumer-event-model.svg)

*Takeaway: `ConsumerRebalanceListener` and `OffsetCommitCallback` run inline
on the caller's task. The background loop keeps spinning during the callback
and gates only the membership state transition on the ack.*

The background-to-app half of the handshake is `BackgroundEvent`
(`internals/events/background_event.rs`). It has three variants, mirroring the
Kafka 4.3.1 event classes:
- `Error { error }`
- `PartitionsRemoved { method_name, partitions, ack }` (`:53`), which carries
  revoked and lost partitions
- `PartitionsAssigned { assigned_partitions, added_partitions, ack }` (`:76`)

The app side drains them in `process_background_events`
(`async_kafka_consumer.rs:3287`), invokes the listener, sends the ack and pokes
the bg `Notify`. The bg side stores the receiver and `try_recv`s it on each
iteration, in `ConsumerMembershipManager::drive_pending_release`
(`consumer_membership_manager.rs:1289`) and `drive_pending_reconcile`
(`:1369`). As a result, a listener that reenters the consumer through a
`ConsumerHandle` (`async_kafka_consumer.rs:187`) cannot deadlock.

If the bg loop blocked on that ack instead, any consumer call the listener
makes would deadlock:
- The listener runs on the app task.
- That task's `poll()` cannot return until the listener does.
- So the loop that has to service the reentrant call must stay free.

Driving the ack with `try_recv` across iterations keeps heartbeats and fetches
flowing while a listener runs.

The assign side has one more step, which comes from Kafka 4.3.1 (KAFKA-20106).
The app task answers `PartitionsAssigned` with
`ApplicationEvent::ApplyAssignment` (`application_event.rs:254`) and awaits
it:
1. The bg task installs the new assignment.
2. The app task then runs `on_partitions_assigned`.
3. The ack finally releases the reconcile.

So `SubscriptionState` is still mutated on the bg task, but only at a point the
app task chooses, inside `poll()`.

![Consumer assign handshake](img/consumer-assign-handshake.svg)

*Takeaway: the assignment is applied on the bg task, but only when the app
task asks for it from inside `poll()`. Fetching for the added partitions starts
only after the listener has returned.*

> `background_event.rs:58` and `:82` still say the bg task "awaits" the ack.
> That describes the earlier blocking shape. The membership manager code is
> authoritative.

![Consumer receive path](img/consumer-receive-path.svg)

*Takeaway: one buffer owns the fetch payload, and everything downstream
borrows slices from it, or, for a compressed batch, from each record's own
buffer. The only per-record deep copy is the one the user's `Deserializer`
chooses to make.*

Receive-path zero-copy holds:
- `CompletedFetch` owns the fetched bytes once.
- The buffer is *moved*, never cloned, into a lazy `BatchCursor`
  (`completed_fetch.rs:250`).
- Compressed batches are decompressed a record at a time, each record into
  a buffer of its own, as Java's `DefaultRecord.readFrom(InputStream, ...)`
  reads it (`RecordStream` in `completed_fetch.rs`); the whole batch is
  never decompressed at once. That buffer is one allocation per record
  beyond the deserializer's output, which `consumer-threading.md` §27 does
  not budget for (the comment on `RecordStream` says why it is taken), and
  a record handed out zero-copy pins only its own bytes.
- The topic name is one `Arc<str>` per fetch (`topic_arc`, `:180`), cloned
  per record.
- `Deserializer<T>` is a sync trait taking `&[u8]`
  (`common/serialization/deserializer.rs:53`).

Headers are the one deliberate owned copy per record, matching Java's
allocation behaviour.

### Admin (`src/admin/`)

The `Admin` trait (`src/admin/mod.rs:242`) has **94 sync `fn` RPC methods
and exactly two `async fn`s (`close` / `close_with_timeout`)**. That is the
shape `.claude/rules/admin-client.md` §1 requires. The trait covers 44 RPCs.

Only 45 methods are required: the 44 options-taking `*_with_options` forms
plus `close_with_timeout`. The other 51 are **trait default methods**. They
translate Java's `default xxx(args)` bodies, which forward to
`xxx(args, new XxxOptions())`.

The naming follows CLAUDE.md §2:
- Where Java declares a no-options overload, it keeps the plain name. So
  `create_topics(&[NewTopic])` forwards to
  `create_topics_with_options(&[NewTopic], CreateTopicsOptions::default())`.
- Where Java has several non-options overloads, each is discriminated by its
  parameter: `describe_topics_with_topic_names` / `describe_topics_with_topics`
  and `list_consumer_group_offsets_with_group_id` /
  `list_consumer_group_offsets_with_group_specs`. Each has its own `…_options`
  partner.
- `close()` is the default that forwards to the required
  `close_with_timeout(Duration)`.

The factories:
- `AdminClient::create(config)` (`admin_client.rs:56`) returns the real client
  as `Box<dyn Admin>`. It calls the crate-private `KafkaAdminClient::new`
  (`kafka_admin_client.rs:284`), which wraps construction errors as "Failed to
  create new KafkaAdminClient".
- `MockAdminClient::create(num_brokers)` (`mock_admin_client.rs:193`)
  constructs the fake.

Both implement `Admin` (`kafka_admin_client.rs:3030`,
`mock_admin_client.rs:654`) and can be boxed as `Box<dyn Admin>`.

**Why sync methods, when the consumer's are async.** The deciding factor is
*where* the blocking happens in Java:
- `Consumer.poll()` itself performs I/O and blocks, so it becomes `async`.
- `Admin.createTopics()` hands the work to a background thread and returns
  immediately with a `*Result` wrapping one `KafkaFuture<T>` per key.
  Blocking is opt-in, at `KafkaFuture.get()`. So the per-RPC methods stay
  plain `fn`s that enqueue a `Call` and return a result struct, and the caller
  awaits the futures it cares about.
- `close()` is `async` because Java's `close(Duration)` joins the background
  thread.

`#[async_trait]` sits on the trait (`mod.rs:238`) only so that `close()` and
`close_with_timeout()` can be dispatched through `Box<dyn Admin>`. It does not
reach the internal `Call` / driver types, which are plain structs driven by
the background task.

`KafkaFuture<T>` (`common/kafka_future.rs:64`) is the type that makes this
work:
- The public view is `Clone` and can be awaited more than once. Its methods
  are `get`, `get_with_timeout`, `is_done`, `all_of` and `then_apply`, whose
  transform returns a `Result` as Java's `BaseFunction` may throw; the
  crate-internal `join_map` combines keyed futures into a map.
- The completable handle is the crate-internal `KafkaFutureImpl<T>`
  (`common/internals/kafka_future_impl.rs:150`), with `complete`,
  `complete_with_error`, `when_complete` and `future()`.
- It is built on shared `Mutex` state plus a `Notify`, not on a `oneshot`,
  because Java's `Future.get()` can be called again by several callers. The
  waiter creates its `notified()` future before checking the state, so a
  completion that lands between the check and the await is not lost.

![Admin dispatch patterns](img/admin-dispatch.svg)

*Takeaway: both dispatch patterns share one background task and one
`NetworkClient`. They differ only in whether the target node is known up front
(`Call`) or must be looked up first (`AdminApiDriver`).*

Both patterns run on one `tokio::spawn`ed `AdminClientRunnable<C: KafkaClient>`
(`admin/internals/admin_client_runnable.rs:84`), which receives new `Call`s
over an mpsc channel. It mirrors the producer's `Sender<C>` and walks the
phases of Java's `AdminClientRunnable.run()`:
1. drain new calls
2. time out expired calls
3. choose nodes
4. maybe issue a metadata call
5. send the eligible calls
6. `client.poll(...)`
7. unassign calls whose node disconnected
8. handle the responses

`AdminMetadataManager` is the admin analog of `ConsumerMetadata`. It tracks
the cluster, the controller and the metadata backoff/deadline state.

Which pattern an RPC uses is a property of the RPC:

- **`Call` / `NodeProvider`**: one request to a node that is known up front.
  Topic CRUD, `create_partitions`, cluster and config administration, log-dir
  administration, elections and reassignments all take this path.
- **`AdminApiDriver` / `AdminApiHandler` / `AdminApiLookupStrategy`**: a
  two-stage engine (lookup, then fulfillment) for RPCs whose target must be
  resolved first.
  - `src/admin/internals/` holds 16 `*_handler.rs` files.
  - It has four concrete strategies: `PartitionLeaderStrategy` (plus
    `PartitionLeaderCache`) for `delete_records` / `list_offsets`,
    `CoordinatorStrategy` for the group and transaction RPCs, and
    `AllBrokersStrategy` / `StaticBrokerStrategy`.
  - The driver batches fulfillment requests per node. On a stale-leader or
    disconnect error it unmaps the affected keys and reruns the lookup,
    through the `Call::set_maybe_retry_fn` / `MaybeRetryOutcome` hook
    (`call.rs:276`, `:61`).

Two behaviours are worth knowing because they are easy to get wrong:
- `describe_configs` and `incremental_alter_configs` route **per resource
  type**. Broker and broker-logger resources go to that specific broker; topic
  and other resources go to the controller or the least-loaded node.
- Quota-exceeded retries carry `ThrottlingQuotaExceeded` / `throttle_time_ms`
  forward and complete again on the final timeout, matching Java's
  `maybeCompleteQuotaExceededException` (`maybe_complete_quota_exceeded`,
  `kafka_admin_client.rs:1100`).

A note on names: the Rust `NodeProvider` enum (`admin/internals/call.rs:103`)
has the variants `Controller { supports_use_controllers }`, `LeastLoaded`,
`LeastLoadedBrokerOrActiveKController`, `MetadataUpdate` and
`ConstantNodeId { node_id, supports_use_controllers }`; the flag is Java's
`supportsUseControllers`. Prose in `status.md` sometimes uses the Java class
names (`ControllerNodeProvider`, `LeastLoadedNodeProvider`,
`ConstantNodeIdProvider`, `MetadataUpdateNodeIdProvider`). They refer to these
variants.

`MockAdminClient` is the user-facing in-memory fake, and it mirrors Java's
method for method:
- A method that Java's mock implements against its in-memory maps is
  implemented here too.
- A method that Java leaves as
  `UnsupportedOperationException("Not implemented yet")` fails with
  `local_unsupported_operation("Not implemented yet")` on the returned future,
  not with a panic, since a public API must not panic (CLAUDE.md §12.1).

Java ships the mock in its test jar. Here it stays public through its
`#[doc(alias = "public-in-rust")]` tag.

The admin client builds its channel builder from `security.protocol` like the
other two clients (`kafka_admin_client.rs:325`), so SSL and SASL/PLAIN work.
`bootstrap.controllers` (KIP-919) is supported: such a client bootstraps from
the controllers, refreshes its metadata with `DescribeCluster` for the
CONTROLLER endpoint, and fails at once every call whose node provider cannot
reach a controller (`UnsupportedEndpointTypeError`), as Java's does.

Beyond the 44 RPCs there is no `ForwardingAdmin`, and there are no
Streams-group, share-group or KRaft raft-voter RPCs (`add_raft_voter`,
`remove_raft_voter`, `describe_metadata_quorum`, `unregister_broker`). Java's
deprecated `listConsumerGroups` and `listClientMetricsResources` are
deliberately not translated (CLAUDE.md §3).

---

## Security

### SecurityProtocol (`common/security/auth/security_protocol.rs`)

```
PLAINTEXT | SSL | SASL_PLAINTEXT | SASL_SSL
```

### SSL/TLS

- `SslFactory` (`common/security/ssl/ssl_factory.rs`): the TLS configuration
  factory, built on rustls.
- `SslConfigs` (`common/config/ssl_configs.rs`): certificate, key and
  truststore configuration. Without a truststore Mozilla's root certificates
  are trusted (the default `webpki-roots` cargo feature); with the
  `platform-verifier` feature the platform verifier decides instead
  (`rustls-platform-verifier`). The C library, the Python wheel and the .NET
  package are built with `platform-verifier` and without `webpki-roots`
  (`rust/Makefile` `build-cdylib`), so no bundle is compiled into them.
- `SslTransportLayer`: async TLS transport through tokio-rustls.
- `SslChannelBuilder`: the TLS channel factory.
- TLS 1.2 and 1.3 are supported.

### SASL (PLAIN mechanism only)

- `SaslConfigs` (`common/config/sasl_configs.rs`): mechanism and JAAS
  configuration.
- `SaslHandshakeRequest/Response`: mechanism negotiation.
- `SaslAuthenticateRequest/Response`: the authentication exchange.
- `SaslClientAuthenticator`
  (`common/security/authenticator/sasl_client_authenticator.rs`): the state
  machine that runs handshake → initial token → intermediate → complete.
  - It implements **PLAIN (RFC 4616) only**
    (`sasl_client_authenticator.rs:28-29`).
  - The state machine is shaped for challenge-response mechanisms, but SCRAM,
    OAUTHBEARER and GSSAPI are not implemented.

All three clients build their channel builder from `security.protocol` through
`ChannelBuilders::client_channel_builder`: the producer
(`kafka_producer.rs:968`), the consumer (`async_kafka_consumer.rs:1899`) and
the admin client (`kafka_admin_client.rs:325`).

> Earlier the admin client passed `SecurityProtocol::Plaintext`
> unconditionally. Comments that give that as the reason are now stale, for
> example `tests/integration/admin_scram_test.rs:66-71`, which also cites
> `status.md:606-609`. The conclusion they draw still holds, but for a
> different reason. The SCRAM and delegation-token suites can create
> credentials but not authenticate with them, because the client implements
> SASL/PLAIN only and both kinds of credential are used through SASL/SCRAM.

### Other security types

- `KafkaPrincipal` (`common/security/auth/kafka_principal.rs`)
- `DelegationToken` / `TokenInformation` (`common/security/token/delegation/`)
- `ScramFormatter` and the internal `ScramMechanism`
  (`common/security/scram/internals/`): RFC 5802 `Hi` through
  `aws_lc_rs::pbkdf2`. This is a narrow helper for SCRAM *credential
  administration*, NOT a SASL/SCRAM client.

### Authenticator trait (`network/authenticator.rs`)

The trait is at `common/network/authenticator.rs:40`. It has two
implementations:
- `PlaintextAuthenticator`: a no-op for PLAINTEXT and SSL connections.
- `SaslClientAuthenticator`: full SASL PLAIN authentication, with the
  handshake/authenticate exchange.

---

## Error Handling

![Error types](img/error-types.svg)

*Takeaway: Java's exception hierarchy flattens into one `Error` enum with a
variant per Java exception. Java's intermediate classes survive as `is_*_error`
predicates, and `KafkaException` is the `KafkaError` struct that every variant
embeds.*

- `Error` (`common/error.rs:2378`) is the single error type that every fallible
  API returns.
  - It is a `#[non_exhaustive]` flat enum with **168 variants**, one per Java
    exception class. Examples: `TopicAuthorization`,
    `ProducerBufferExhausted`, `ConsumerOffsetOutOfRange`,
    `CorrelationIdMismatch`.
  - It includes the `java.lang` / `java.util` runtime exceptions, under the
    `Local` prefix: `LocalIllegalArgument`, `LocalIllegalState`,
    `LocalUnsupportedOperation`, `LocalConcurrentModification`, `LocalTimeout`
    and others.
  - `KafkaError(KafkaError)` is the variant for a bare `KafkaException`.
- Each variant's payload lives in its own file: 149 under `common/errors/`,
  plus `consumer/consumer_*_error.rs` and
  `producer/producer_buffer_exhausted_error.rs`, as CLAUDE.md §2 requires.
  Module-prefixed names (`Consumer…`, `Producer…`) avoid collisions with
  `common` errors of the same Java name.
- `KafkaError` (`common/kafka_error.rs:84`) is Java's `KafkaException` base,
  `{ error: Errors, custom_message: Option<String>, source: Option<Box<Error>> }`.
  Every payload embeds one.
- The ambassador-delegated traits forward to that embedded base: `ErrorCode`
  (`error.rs:1281`), `ErrorName` (`:1307`), `ErrorMessage` (`:1506`) and
  `ErrorSource` (`:1528`).
- The crate-private `ErrorHierarchy` trait (`error.rs:166`) encodes Java's
  `extends` chain. Each intermediate Java class is a predicate on `Error`,
  with public forms from `error.rs:3234`:
  - `is_kafka_error`, `is_api_error`, `is_retriable_error`,
    `is_refresh_retriable_error`, `is_timeout_error`
  - `is_invalid_metadata_error`, `is_invalid_configuration_error`,
    `is_unsupported_version_error`, `is_application_recoverable_error`
  - `is_invalid_offset_error`, `is_consumer_invalid_offset_error`,
    `is_consumer_offset_out_of_range_error`
  - `is_out_of_order_sequence_error`, `is_serialization_error`
  - `is_authentication_error`, `is_authorization_error`

  They are not complements of each other. For example, `Serialization` is a
  `KafkaException` but not an `ApiException`. A crate-private Java subclass with no
  public variant is a crate-private kind on its parent's payload: Kafka 4.4's
  `UnsupportedProtocolFieldException` is `UnsupportedVersionError` with
  `UnsupportedVersionKind::UnsupportedProtocolField`
  (`common/internals/unsupported_protocol_field_error.rs`). `is_transaction_abortable_error`
  (`:1650`) tests a single leaf class.
- Fatality is **not** a predicate on `Error`, because the same class is fatal
  in one context and recoverable in another. It is
  `RequestUtils::is_fatal_error(&Error)` (`common/requests/request_utils.rs:63`),
  crate-private like its Java home.
- `Errors` (`common/protocol/errors.rs:37`) is the crate-private wire-code
  enum. It has **138 variants** covering codes `-1..=136`. `Errors::error()`
  (`errors.rs:613`) builds the `Error` variant for a code.

---

## Code Generation

![Code generation pipeline](img/codegen-pipeline.svg)

*Takeaway: no generated code is checked in. `build.rs` re-derives every
message type from the JSON specs on each build, and the crate sees them
through one crate-private `generated` module.*

### Pipeline

1. JSON specifications live in `generator/messages/`: 198 Kafka protocol
   definitions, the same set as Apache Kafka 4.3.1. They are a copy of the
   `kafka` submodule's `clients/src/main/resources/common/message/`, because
   the crates.io package cannot reach the submodule, and
   `cargo xtask check-generated` fails when the copy differs from it.
2. The generator code in `generator/src/` parses the specs and emits Rust
   code.
3. `build.rs` invokes the generator at build time.
4. The output is `OUT_DIR/generated/`, with one `.rs` file per message type.
   It is re-exported through the `pub(crate) mod generated` in `lib.rs`
   (`lib.rs:109-113`). Java's generated `org.apache.kafka.common.message`
   package is not public API, so neither is this module.

The generator's own translation of `org.apache.kafka.message` (`CodeBuffer`,
`Versions`, `FieldType`, `FieldSpec`, `StructSpec`, `MessageSpec`,
`SchemaGenerator`, …) lives in `generator/src/message/`, not `src/message/`.

### Generated Artifacts

- Concrete data structs (e.g. `ApiVersionsRequestData`, `MetadataResponseData`)
- `Message` trait implementations (versioned read/write/size)
- `ApiMessage` implementations with `api_key()`
- Builder setters, Eq/Hash/Display derives
- 4 test-only message types from `generator/test-messages/`, generated into a
  `#[cfg(test)]` `test_generated` module (`lib.rs:120`)

---

## Key Dependencies

Verified against `Cargo.toml`.

| Crate | Version | Purpose |
|-------|---------|---------|
| tokio | 1.x | Async runtime (net, io-util, rt, rt-multi-thread, macros, time, sync, signal) |
| tokio-util | 0.7 | `CancellationToken` for `wakeup()` |
| async-trait | 0.1 | `Consumer` / `Admin` dispatch traits, `ConsumerRebalanceListener`, `OffsetCommitCallback` (not `Producer`; see above) |
| ambassador | 0.5 | Delegates the `Error*` traits from `Error` to each variant's payload |
| futures-util | 0.3 | Future combinators |
| tokio-rustls | 0.26 | Async TLS |
| rustls | 0.23 | TLS implementation (TLS 1.2 + 1.3); PEM cert/key parsing via its re-exported `pki_types::pem::PemObject` |
| rustls-platform-verifier | 0.7 | Optional (`platform-verifier` feature): the platform's certificate verifier when no truststore is configured (Java: the JDK default trust store): the OS verifier on macOS and Windows, the OS root store on Linux (`SSL_CERT_FILE` / `SSL_CERT_DIR` override it) |
| webpki-roots | 1.0.10 | Optional (`webpki-roots` feature, default): Mozilla's root certificates, trusted when no truststore is set and the `platform-verifier` feature is off |
| aws-lc-rs | 1 | rustls crypto provider, and PBKDF2-HMAC for `ScramFormatter::hi` (already a transitive dependency through rustls, so no extra compiled crate) |
| bytes | 1 | Buffer handling on the receive path |
| flate2 / snap / lz4_flex / zstd | 1 / 1 / 0.11 / 0.13 | Record-batch compression codecs |
| crc32c | 0.6 | Record-batch CRC |
| crc32fast | 1 | CRC-32 key hashing for the default partitioner |
| indexmap | 2 | Ordered HashMap |
| rustc-hash | 2 | FxHash for the Selector's per-poll channel maps |
| dashmap | 6 | Concurrent maps |
| uuid | 1 | UUID generation (v4) |
| rand | 0.9 | Randomization |
| regex | 1.0 | Consumer internal-topic and pattern matching, generator |
| serde / serde_json | 1.0 | Serialization for config and generator |
| generator | path | The code generator crate (also a build-dependency) |
| log | 0.4 | Logging facade |
| env_logger | 0.11 | Optional (`ffi` feature) / dev |
| cbindgen | 0.29 | Optional build-dependency: C header generation for the `ffi` feature |
| testcontainers(-modules) | 0.27 / 0.15 | Dev-only: Dockerised broker fixtures |
| rcgen | 0.13 | Dev-only: self-signed certificate generation |
| tonic / prost / tokio-stream / paste | 0.12 / 0.13 / 0.1 / 1 | Dev-only: multilanguage gRPC tests |

Release profile: `lto = "fat"`, `codegen-units = 1`, and **not**
`panic = "abort"`. `std::sync::Mutex` poisoning (`consumer-threading.md` §16)
needs unwinding.

Cargo features: `integration-tests`, `multilanguage-tests`, `ffi`.

---

## Test Infrastructure

### Unit Tests (4211 lib tests; 4464 with `ffi`)

- Message serialization/deserialization round-trips
- Protocol encoding (varint, flexible versions, tagged fields)
- Generated message type validation
- Network client with MockSelector
- Per-record allocation-budget assertions via `src/test_alloc_tracker.rs`
- `src/integration_tests/` (`#[cfg(all(test, feature = "integration-tests"))]`,
  `lib.rs:125-127`): the Docker-backed suites that need crate-private types —
  ApiVersions, connection, metadata and SSL/SASL. The public-API suites stay
  in `tests/integration/`.

### Integration Tests (27 files, 109 `#[tokio::test]`s, feature-gated)

- They require `--features integration-tests` and Docker.
- They use `testcontainers` with Kafka 4.2.0 (`tests/common/kafka_cluster.rs:36`),
  one minor version behind the 4.3.1 source the client is translated from.
- The consumer suites mirror Java's `PlaintextConsumerTest` family (assign,
  callback, commit, fetch, poll, subscription), plus
  `sasl_ssl_consumer_test`.
- The producer has `producer_transactions_test`.
- There are admin suites for topics, configs, groups, ACLs/quotas, SCRAM,
  delegation tokens, log dirs, elections/reassignments/offsets and
  transactions. Several need special fixtures: a broker with two
  `KAFKA_LOG_DIRS`, a 3-broker cluster, or an authorizer-enabled broker.
- The multilanguage cases come from macro expansions, not from
  `#[tokio::test]` attributes: `multilanguage_admin_test.rs` and
  `multilanguage_consumer_test.rs` for admin and consumer, and the
  `multilanguage_test!` uses inside `producer_test.rs` /
  `producer_transactions_test.rs` for the producer. So the attribute count
  above understates the suite.
- Infrastructure lives in `tests/common/`: `ClusterConfig`, `ClusterPool`,
  `KafkaCluster`, `TestContext`, `BackendFactory` / `BackendPool`, and
  `test_certs` for certificate generation.
- The `performance` target is `test = false` in `Cargo.toml`, so latency
  budgets never run under full-suite load. Invoke it explicitly.

### Cargo test targets

There are four test targets, three of which run under a plain `cargo test`:
- `producer` (`tests/producer/main.rs`)
- `consumer` (`tests/consumer/main.rs`)
- `integration`, auto-discovered from `tests/integration/main.rs` and gated
  behind `#![cfg(feature = "integration-tests")]`
- `performance`, which is `test = false`

`tests/common/` is a shared module included by the targets, not a target of
its own.

### Test commands

`make verify` (repository root) runs `build`, the Rust checks
(format-check, check-generated, lint), `test`, and the Python checks
(`make -C python check`). `build` and `test` cover the Rust, C and Python
sides. For Rust only, use `make -C rust verify`.

The xtask subcommands are `format`, `format-check`, `check-generated`,
`generate-error-codes`, `java-deprecated`, `lint`, `lint-custom`
(optionally one rule name and `--no-baseline`), `ffi-baseline`,
`doc-hygiene`, `lint-fix`, `coverage`, `coverage-lcov`, `coverage-all`,
`test-multilanguage` and `producer-perf-test`.

---

## Bindings and Auxiliary Components

Everything below is in this repository and built by `make build`, but sits
outside the Rust client library proper.

![Bindings layering](img/bindings-layering.svg)

*Takeaway: the C API mirrors the Rust surface one-to-one under CLAUDE.md §4.
A Rust `async fn` crosses twice (a blocking entry point and a `_cb` twin whose
completion is queued on the client's callbacks vector); a sync `fn` crosses
once. No Rust thread ever runs a user callback. Both bindings are thin layers
over that surface.*

### C FFI (`src/ffi/`, feature `ffi`)

The module is gated on the `ffi` feature, which also turns on the `cbindgen`
build-dependency that emits `rust/target/include/confluent_kafka.h` (33.9K
lines). Only crate types that are public have bindings (CLAUDE.md §4). The
layout mirrors the crate: one file per Java class under `src/ffi/common/`,
`producer/`, `consumer/` and `admin/` (269 files, 2354 exported symbols),
plus the package-less helpers:

| File / directory | Exported symbols | What it holds |
|------------------|-----------------:|---------------|
| `common.rs`, `common/` (106 files) | 846 | `kafka_common_Error_t` (factories, accessors, payload views), `TopicPartition`, `Node`, `Uuid`, `Cluster`, ACL / quota / resource / config types, metrics, serialization, enum singletons |
| `error_predicates.rs` (generated) | 172 | `kafka_common_Error_is_<class>_error`, `kafka_common_Error_e` |
| `util.rs` | 14 | `kafka_List_t`, `kafka_Map_t`, `kafka_Bytes_t`, `kafka_string_destroy` |
| `kafka_future.rs` | 12 | the one generic `kafka_common_KafkaFuture_t` (`get`, `get_cb`, `is_done`, `all_of`, `then_apply` through a `BaseFunction_t` interface, `completed_future`) |
| `callback_queue.rs` | 0 | `CallbackQueue`: the per-client callbacks vector behind `__execute_callbacks` / `__set_callbacks_notify` |
| `producer/` (9 files) | 132 | `kafka_producer_Producer_t` interface, `KafkaProducer_t` / `MockProducer_t` with `__as_Producer`, `Callback_t` (the `callback_id` protocol), `Partitioner_t`, `ProducerConfig_t`, records and metadata |
| `consumer/` (16 files) | 306 | `kafka_consumer_Consumer_t` interface, `KafkaConsumer_t` / `MockConsumer_t` with `__as_Consumer`, `ConsumerRebalanceListener_t` / `OffsetCommitCallback_t` (the `callback_id` protocol), `Deserializer_t`, `ConsumerHandle_t`, `ConsumerConfig_t`, records |
| `admin/` (132 files; `options/` 46, `rpc.rs` 96 invokers) | 857 | `kafka_admin_Admin_t`, `AdminClient_create`, `MockAdminClient_t` with `__as_Admin`, one `<Rpc>Options_t` per Java options class, one `<Rpc>Result_t` per Java result class with per-key `KafkaFuture_t`s, every admin data class |

The conventions, each enforced by `cargo xtask lint-custom check-ffi-translation`
(`xtask/src/lint_custom/ffi_translation.rs`, which derives the expected C
shape of every public Rust item from its signature and compares it with the
`#[unsafe(no_mangle)]` exports; `xtask/ffi-baseline.txt` holds the five
by-design gaps, all closure parameters whose C shape the lint cannot derive):

- **Error slot.** A fallible function returns its value (or `void`) and takes
  a trailing `kafka_common_Error_t **out_err`: not NULL, `*out_err` NULL on
  entry (GLib's `GError` rule; a NULL `out_err` leaves the error nowhere to
  go, so the process aborts when there is one). On failure
  it stores an owned error there and returns its type's failure value (NULL,
  a NULL `kafka_Bytes_t`, 0 for `int8_t`, -1 for the other integers); the
  caller tests `*out_err`, never the value, since NULL and -1 can be answers.
  The value and the error come from one helper, `deliver_value` / `deliver_unit` in
  `src/ffi/common.rs`, over the `FailValue` trait, so a body's failure value
  and a panic's cannot diverge. The interface method pointers the caller
  implements (serializer, deserializer, `Headers` add/remove,
  `KafkaFuture_BaseFunction_apply`) take the same shape. Errors are
  classified with the predicates, never by code comparison; payload-carrying
  errors expose a view type such as `kafka_common_ResourceNotFoundError_t`.
- **One entry point per Rust method, named like the Rust method**
  (`subscribe_with_topics`, `describe_topics_with_topic_names_options`,
  `AdminClient_create`); `*OptionsBuilder` types get `_new` / `set_*` /
  `build`. A Rust `async fn` additionally gets a `_cb` twin taking
  `(<fn>_cb_t cb, void *opaque)` whose `cb(value, error, opaque)` is queued on
  the client's `CallbackQueue` and run by `<Client>__execute_callbacks()` on the
  pumping thread; `<Client>__set_callbacks_notify(fn, opaque)` fires once per
  empty→non-empty transition and may only schedule. There are 80 `_cb` twins
  and no `_async` functions; Java's `commitAsync` keeps its name.
- **Fixed-width scalars only**: `int8_t` for `boolean` / `byte`, no `bool`,
  `usize` or unsigned type in any signature, byte buffers as `kafka_Bytes_t`.
- **Enums** cross as borrowed per-value singletons (`kafka_common_IsolationLevel_read_committed()`),
  with a `<Enum>_e` C enum and `<Enum>__enum(p)` for `switch`; data-carrying
  variants (`kafka_admin_OffsetSpec_for_timestamp`) are owned.
- **Traits** C implements are interfaces: `<Interface>_new(void *self, <method>_fn_t ...)`
  with the caller owning `self`; a method that is `async fn` in Rust returns
  `void`, takes an `int64_t callback_id` and reports through
  `kafka_consumer_Consumer__set_callback_result(consumer, callback_id, result, error)`:
  `error` is `NULL` on success, otherwise owned and taken over (`result` is
  then ignored and stays the caller's); on success `result` is the method's
  return value, taken over as its `_fn_t` documents, `NULL` for a void method
  (every method the consumer invokes). Each consumer keeps its own ids, so
  `consumer` is the one that invoked the method, except for an id from a
  standalone invoker (`ConsumerRebalanceListener_on_partitions_*`,
  `OffsetCommitCallback_on_complete*`), which is routed by the id alone.
  The producer's delivery callback follows the same protocol, although
  `onCompletion` is not `async` in Rust: the asynchronous
  `kafka_producer_Callback_on_completion_async_fn_t` takes a trailing
  `callback_id` and reports through
  `kafka_producer_Producer__set_callback_result(producer, callback_id, NULL, error)`,
  inline or later from any thread, while the synchronous
  `kafka_producer_Callback_on_completion_fn_t` is complete when it returns and
  stores its error in a trailing `out_err`. The record's C future completes with the
  record's own outcome, and `flush`, `commit_transaction`, `abort_transaction`
  and `close` return, only once the callbacks of the records they cover
  reported, as Java fires the callbacks before `produceFuture.done()` and
  joins its I/O thread on close; a blocking form runs the producer's callback
  queue on the waiting thread meanwhile. A reported error is Java's throwing
  `onCompletion`: logged, failing nothing, for every record, since the
  asynchronous callback is queued and runs after the completion that fired it
  (a declared difference where Java's throw leaves the call:
  `kafka_producer_Callback_new_async` in `doc-contract-changes.md`). The error a synchronous callback
  stores is logged the same way on the I/O task; where Java calls
  `onCompletion` with no `try` (a record failing inside `send`, a
  `MockProducer` completing a record) it leaves the call that ran the
  callback, as a typed unwind through the core (`ffi::common::CallbackThrow`)
  that the export's guard stores in `out_err` (a `_cb` form or a queued send
  delivers it to `cb`), so the mock never completes that record's future. `close`'s timeout bounds only the
  Rust close, the report wait after it is unbounded like Java's final
  `ioThread.join()`; `_destroy` resolves any report still missing, so no
  future or waiter hangs. Inside a delivery callback `flush` fails with Java's
  error and `close` does not wait (Java's self-join guard). An
  unknown or repeated id is ignored and its error freed. A binding whose callback
  raised one of its own language's errors reports
  `kafka_common_Error_local_callback(message, opaque)`: `LocalCallbackError`
  (no Java class) sits outside the Kafka hierarchy, so the client wraps it as
  Java wraps a listener's foreign `Throwable` and it comes back as the cause,
  where `kafka_common_LocalCallbackError_opaque` returns the pointer as given.
  Rust never dereferences, frees or retains it; the Python binding passes the
  exception object, keeps it in a per-operation stash, and swaps it back in
  (the same instance for a `KafkaError` or `KeyboardInterrupt`, Java's
  unwrapped `KafkaException`; otherwise as the wrapper's `__cause__`). A Rust class implementing a
  trait exposes a borrowed `<Class>__as_<Interface>()` view (48 of them: the
  three mocks, `KafkaProducer`, the built-in serdes and partitioner, the
  metrics stats).
- **Generics are `void *`**: K/V, `KafkaFuture<T>` values, list and map
  elements. With a NULL serializer/deserializer the `void *` is a
  `kafka_Bytes_t *`, written straight into the batch (CLAUDE.md §14) or
  borrowed from the fetch buffer, or a compressed record's own buffer.
- **Collections** are the package-less `kafka_List_t` / `kafka_Map_t` of
  `void *`: inputs hold borrowed elements; outputs are owned, except the
  borrowed view lists, and are sorted deterministically.
- **Panics never cross the boundary.** Every export carries `#[ffi_guard]`
  (proc-macro crate `rust/ffi-macros`), which wraps the body in
  `catch_unwind`; `ffi::tests::test_every_exported_function_is_guarded` fails on
  an unguarded export. Two kinds of panic reach it:
  - A **type precondition** (CLAUDE.md §4): a NULL mandatory pointer — a handle,
    a string, a list or map, an element, a function pointer — is checked by the
    `ffi::precondition` helpers (`require_ref`, `require_str`, `require_fn`, …),
    which panic with a typed `PreconditionPanic` carrying Java's error and
    message: `LOCAL_NULL_POINTER` (Java's `NullPointerException`, "<parameter>
    must not be null") unless Java checks the argument with an error of its own
    (`assign(null)`'s `IllegalArgumentException`, "Topic partitions collection
    to assign to cannot be null"). The guard reports that error as it is, never
    wrapped. `cargo xtask lint-custom check-ffi-null-checks` fails on a pointer
    parameter dereferenced without one of the helpers.
  - Any **other** panic is a library bug, reported as a `LOCAL_ILLEGAL_STATE`
    error whose message begins "Rust panic caught at the FFI boundary in
    <function>".

  A fallible function stores either in `*out_err` and returns its failure value,
  as on any other failure. A `_cb` function delivers either exactly once
  through its completion, whether it happened on the calling thread or on the
  task running the operation; the three completions without an error parameter
  (`Admin_close_cb`, `Admin_close_with_timeout_cb`,
  `Callback_on_completion_cb`) fire with `opaque` alone. A function of
  `confluent_kafka.h` with no error channel (neither fallible nor a `_cb`) has
  nowhere to report it, so it **aborts** the process after logging the error
  (`ffi_guard_abort`): a NULL mandatory argument is a bug in the C program,
  and returning a made-up value would hide it. Its `_err` twin in
  `confluent_kafka_bindings.h` reports it instead. A task owning a callback
  runs its body under `catch_task_panic`, so a panic inside it still completes
  the callback once, and is spawned through `spawn_callback_task`, which aborts
  the process if Tokio itself panics while spawning it: unwinding there would
  let the guard fire a callback the task may already have queued. The full
  contract opens the C header (`rust/cbindgen.toml` `header`) and the
  `src/ffi/mod.rs` module docs. After a bug panic the handle it hit should be
  destroyed, and its `_destroy` still frees it and runs its pending callbacks
  once each. `_destroy(NULL)` stays a no-op.
- **Two headers: `confluent_kafka.h` for C, `confluent_kafka_bindings.h` for
  language bindings.** Aborting on a panic is acceptable to a C programmer,
  for whom it marks a bug, but a binding must raise whenever Rust panicked
  (a `None` its user passed included), without turning every Java
  precondition throw into a `Result`. So
  `#[ffi_guard]` also emits a twin `f_err` for every export `f` that is neither
  fallible nor a `_cb`, and `rust/build.rs` writes the second header from the
  same cbindgen IR, declaring each such function only as its twin.
  `confluent_kafka.h` declares no twin:

  | `f` in `confluent_kafka.h` | in `confluent_kafka_bindings.h` |
  |---|---|
  | fallible, `T f(args, kafka_common_Error_t **out_err)` | `f` itself, no twin |
  | a `_cb` function | `f` itself, no twin: the completion is the channel for every outcome, a caught panic included |
  | any other `T f(args)`, `void` included | only `T f_err(args, kafka_common_Error_t **out_err)`: on a caught panic it stores the error in `*out_err` and returns the failure value of its return type where `f` aborts (NULL, 0, -1, a NULL `kafka_Bytes_t`), otherwise what `f` returns |

  A twin has `f`'s documentation and preconditions, and `out_err` the contract
  above; a precondition panic is its own error (`LOCAL_NULL_POINTER` or Java's),
  any other caught panic `LOCAL_ILLEGAL_STATE`, its message naming the twin. A
  program includes one header, never both.
  Function-pointer typedefs are the same in both, since the caller implements
  them. `ffi::tests::test_bindings_header_declares_the_twin_of_every_export`
  and `test_fallible_declarations_end_in_out_err` pin both headers against the
  exports, `c/tests/test_bindings_header.c` compiles against the bindings
  header alone, and `python/tools/ffi_twins.py` fails the Python extension on
  any C API name the bindings header does not declare.
- **Every `unsafe` block states why it is sound.** Clippy's
  `undocumented_unsafe_blocks` and `unnecessary_safety_comment` are denied
  (`rust/Cargo.toml`), so each block and `unsafe impl` carries a `// SAFETY:`
  comment naming the invariant and where it is established, usually a
  precondition in the export's `# Safety` rustdoc, which is also its C header
  text. A borrowed handle (`kafka_common_Error_source`, payload and
  struct-field accessors, view lists) lives as long as its owner and is never
  passed to its own `_destroy`.

Values delivered by a `kafka_common_KafkaFuture_t` are borrowed from the
future and live until `kafka_common_KafkaFuture_destroy`; Java's `Future.get()`
may be called any number of times, and a `void *` cannot be cloned per call
(`src/ffi/kafka_future.rs` module docs).

The consumer handle keeps its `ConsumerKind` behind a non-reentrant
single-owner guard: a second thread that enters while another holds it gets
`LocalConcurrentModification` ("KafkaConsumer is not safe for multi-threaded
access.") rather than being serialized, Java's `acquire()/release()` contract;
`wakeup()` bypasses the guard. The state reads (`assignment`, `subscription`,
`paused`, `current_lag`, `group_metadata`) take it too and report a refusal
through their error result, as Java's `acquireAndEnsureOpen()` throws;
`metrics()` reads through the handle without it, as Java's `metrics()` takes no
`acquire()`. `ConsumerHandle_t` is the reentrant-safe path a
C rebalance listener uses to call back into the consumer while `poll` holds
the guard (consumer-threading.md §31/§41).

The producer keeps a submission outbox for `send_cb` /
`send_with_callback_cb`: `flush`, `close` and every transaction-control
operation, blocking or `_cb`, drain it first (`producer-transactions.md` §13),
so a send that has returned is always included in the next commit, abort or
flush. A timed `close(Duration)` bounds that drain by its timeout and closes
with the time left, as Java's timeout bounds the whole call; a record the drain
did not reach then fails as a send after close.

The admin surface is Java-faithful (admin-client.md §1, §5): each RPC is a
sync call returning a `<Rpc>Result_t` whose `_values()` map holds one
`kafka_common_KafkaFuture_t` per key, with `_all()` and the typed refinements
(`CreateTopicsResult_num_partitions(topic)`); only `close` has `_cb` twins.
`AdminClient_create(config, &out)` returns an owned `kafka_admin_Admin_t`;
`MockAdminClient_create` returns a `MockAdminClient_Builder_t` (Java's static
`create()` returning a `Builder`), whose `_build` returns a class handle viewed
through `__as_Admin`, as do the `MockAdminClient_new` constructors.

The first client created from C initializes the default `RUST_LOG` logger
(`src/ffi/common.rs`, `init_default_logger`).

### Python client (`python/`)

The `confluent_kafka` package is the Java producer and consumer surface in
Python. It is generated from CLAUDE.md's `## Python Binding Conventions`, the
Java source and the C header, and [python/README.md](../../python/README.md) is
its user guide.

It mirrors Java's packages with `clients` dropped (`confluent_kafka.producer`,
`.consumer`, `.common`, `.common.errors`, `.common.serialization`, …), one file
per Java class. Each family has a non-instantiable base, a `Kafka*` client, a
`Mock*`, and an `Async*` peer of each.

`MockProducer` and `MockConsumer` (and their async peers) are plain Python
translated from Java's mocks, as CLAUDE.md's "Implementation over the FFI"
requires (`producer/_mock_core.py`, `consumer/_mock_core.py`); the FFI's `Mock*`
entry points serve the C binding. The other clients call the FFI through the hand-written CPython extension `_confluentkafka.c`, a
marshalling layer that links the `confluent_kafka` cdylib
(`python/setup.py:37-40`). `setup.py` resolves the library under
`../rust/target/`, and `CONFLUENT_KAFKA_LIB_DIR` overrides that. The error
classes and the config key-type table (`_config_types.py`) are generated from
the Java sources by `cargo xtask generate-error-codes`.

Each module offers a synchronous and an asyncio family. Both submit every
blocking-in-Java operation through its `_cb` twin, never a blocking native
call, and differ only in where the queued callbacks run, that is, who calls
`<Client>__execute_callbacks`. `<Client>__set_callbacks_notify` only signals or
schedules; it never runs a callback.
- **Sync producer.** Each waiting call (`flush`, `partitions_for`, the
  transaction operations, `close`) waits in Python in 100 ms slices, so
  `Ctrl-C` is seen. On `KeyboardInterrupt` the operation is let finish, then
  the interrupt is re-raised and the producer stays usable; a `close()` is
  forced instead. The completions, meaning the `send()` callbacks and the
  waiting calls' results, run on one background completion thread per
  producer. That thread loops on the extension's `Producer_poll`, which waits
  on the condvar the notify hook signals and then runs
  `Producer__execute_callbacks`. So `send()` callbacks run one at a time, in
  completion order, and never on the caller's thread. A callback reports when
  it returns (its exception, if it raised, logged as Java logs it); an
  `async def` callback is closed and a `TypeError` logged.
- **Sync consumer.** A waiting call (`poll`, `commit`, `committed`, `close`,
  ...) submits the `_cb` form and waits in 100 ms slices on a
  `threading.Event` the notify hook sets. Between slices it drains
  `Consumer__execute_callbacks` on its own thread. So the completion, the
  `ConsumerRebalanceListener` methods and the `OffsetCommitCallback` run on
  the waiting thread, inside the call that delivers them, and the rebalance
  does not advance before the listener returns (`consumer-threading.md`
  §31). On `Ctrl-C` the consumer calls `wakeup()` once, lets the call end,
  and re-raises `KeyboardInterrupt`.
- **Async families.** The notify hook schedules a drain on the event loop
  with `loop.call_soon_threadsafe`, so every completion and every queued
  interface call runs on the loop thread.
  - The producer and the admin client are bound to one event loop: the one
    running when they are constructed, or else the loop of their first async
    call. A call from another loop raises `RuntimeError` (`"<Class> is bound to
    a different event loop"`), as asyncio's own primitives do.
  - The producer pumps on its loop, and once on entry to each async method.
    Once that loop has closed, the pump runs on one helper thread instead
    (one at a time), so a completion left for it is dropped promptly, reported
    at once. A `send()` callback runs on the producer's loop and reports through the extension's
    `Producer__set_callback_result(h, callback_id, error)` after it returned;
    an `async def` callback is awaited there first, and later completions for
    that loop wait behind it, so callbacks stay one at a time in completion
    order. Inside its own `async def` callback `flush()` raises Java's error,
    `close()` does not wait, and a transaction-end call is bounded by
    `max.block.ms`.
  - An awaiting consumer call drains on its own loop. A coroutine listener
    method is awaited there and reports through the extension's
    `Consumer__set_callback_result(h, callback_id, error)`, which passes a
    `NULL` result to the C function, the listener methods being void.
- **Futures and the admin client.** Every future the package hands out is a
  `KafkaFuture` (sync clients) or `AsyncKafkaFuture` (async clients) in
  `confluent_kafka.common`: over a core `kafka_common_KafkaFuture_t` through
  the extension's future object (`is_done`, `get_cb`), or over Python state
  for the mocks and the dependants (`then_apply`, `when_complete`, `all_of`).
  `get()` only waits, in short slices, and raises `ExecutionError` with the
  failure as its `__cause__`. An admin RPC returns its `*Result` at once, as
  Java's; the Result's per-key futures are the core's, completed through
  `get_cb` when the response arrives. The sync `KafkaAdminClient` has one
  daemon pump thread that drains `Admin__execute_callbacks` when the client's
  notify hook fires, so `then_apply` functions and `when_complete` actions run
  there; `AsyncKafkaAdminClient` drains on its event loop.
- **One drainer per client.** `<Client>__execute_callbacks` keeps the GIL from
  the first callback of a drain to the last, rather than releasing it after
  each callback and taking it again for the next. A second thread entering
  the drain would then block inside the native call holding the GIL while the
  first waits for the GIL, so each client has exactly one drainer: the sync
  producer's completion thread, the sync admin client's pump thread, the
  consumer's calling thread (a consumer refuses a concurrent call), or the
  async client's loop. A hop onto the loop from a callback already running on
  it uses `loop.call_soon`, since `call_soon_threadsafe`'s self-pipe write
  would release the GIL mid-drain.

The extension starts no thread. The Python-side threads are:
- the sync producer's completion thread;
- the sync admin client's pump thread;
- the async producer's and async admin client's helper pump, once their loop
  has closed.

Blocking C entry points are used only where the call cannot park: the
re-entrant `ConsumerHandle` inside a listener.

`begin_transaction` does not wait in Java, but its C entry point first drains
the records already sent, like every transaction-control operation
(`producer-transactions.md` §13), so it has a `_cb` twin and both Python
families wait on it like the other control operations.

Deviations recorded in the package's module docstrings:
- Backpressure is Java's, not master's `Producer_drain` / on-space-available
  machinery: `send()` returns only once its record is with the producer, as
  Java's returns once `doSend` appended it. The record is queued on the
  submission task, which hands records to the producer one at a time, in
  order; there the metadata wait and the wait for `buffer.memory` space are
  bounded by `max.block.ms`, as in Java. `send()` waits on two futures: an
  internal one, which the `send_with_callback_cb` completion resolves at the
  handover with the record's future or with the error Java's `doSend`
  rethrows (which `send()` raises), and the record's own future, which
  `send()` returns and the delivery callback completes. So the submission
  queue holds at most one record per sending thread or task. The one
  deviation: `submission_loop` waits for one record at a time, so the k-th
  caller waiting behind a full buffer can wait up to k × `max.block.ms` before
  its record fails, where each Java `send()` waits at most `max.block.ms`,
  whatever the number of sending threads.
- A call from inside a `send()` callback cannot have its completion run,
  since that runs on the thread the callback blocks. There, `send()` does not
  wait for its record to reach the producer. `init_transactions`,
  `begin_transaction`, `send_offsets_to_transaction`, `commit_transaction`,
  `abort_transaction` and `partitions_for` raise `TimeoutError` after
  `max.block.ms`; the operation itself may still complete. For
  `begin_transaction` that can leave the core in a transaction although the
  call raised: a retry raises Java's `IllegalStateError` (the transaction is
  already in progress). No binding-side fix: a timed-out wait cannot tell
  whether the core began, and not waiting would drop `begin_transaction`'s
  own errors. What a `send()` from a callback would raise goes to its
  callback and future instead.
- Inside a consumer callback, a listener re-enters the consumer through the
  guard-free `ConsumerHandle`, since the outer call holds the single-owner
  guard. Two calls raise `ConcurrentModificationError` at once, because their
  completion would be queued behind the running callback, where a nested drain
  cannot reach it:
  - an operation the handle lacks (`poll`, `subscribe`, `close`, ...);
  - a `commit_nowait()` with a callback.

  A coroutine listener on the sync `Consumer` raises `TypeError`.
- Fetched key, value and header bytes are `memoryview`s over the fetch
  batch. The extension's C-mock batch path still copies them, because its
  pinned buffers die with the consumer.
- A `CorrelationIdMismatchError` raised by the core reads -1 for both
  correlation ids (`_errors.py` `_CORE_DEFAULTS`): Java's class sits in
  `common.requests`, so the Rust payload is crate-private and the C API has no
  accessor for them (CLAUDE.md §4).

The admin binding is `confluent_kafka.admin`, generated from the same
conventions over the same FFI. `grpc_server.py`,
`grpc_server_async.py` and `grpc_translate.py` back the Python arm of the
multilanguage tests, and `soak/` holds the long-running soak client.

### Multilanguage test harness

The same producer, consumer and admin scenarios run on six arms: the native
Rust client and, through gRPC, the Python binding (sync and asyncio), the C
binding and the .NET binding (sync and async). Each binding has a small test
server in its own Docker image (`python/grpc_server.py`,
`python/grpc_server_async.py`, `c/grpc_server/`, `dotnet/grpc-server/`).
`rust/multilanguage-test-server/` holds the gRPC protocol they share. The
`multilanguage-tests` feature, which implies `integration-tests`, generates the
five gRPC arms. See [multilanguage-tests.md](multilanguage-tests.md) for how the
harness works.

### Benchmark harness

`consumer-perf/` is a workspace member that holds the consumer benchmark
driver. `tests/performance/` is the latency-budget cargo target, kept out of
ordinary runs by `test = false`. The Python and C producer perf tests live
under `python/test/performance/` and `c/tests/producer_perf_test.c`.

---

## Where the history lives

This document deliberately carries no step-by-step record. For how and when
each piece arrived, including the plans and reviews, see `design/history/`.
For what is done and what is still open, see [status.md](status.md).
