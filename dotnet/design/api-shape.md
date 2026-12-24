# The target: the .NET API shape

Moved from `dotnet/CLAUDE.md` §3; cited as `dotnet/CLAUDE.md §3 rule N`.

Mirror the **Java** client in idiomatic C#. The producer surface is **generic-only**
(M11/P5 — Java's single `Producer<K,V>`, no bytes sibling; the non-generic bytes types
were **removed**, bytes users write `<byte[], byte[]>` + `Serdes.ByteArray()`, exactly as
the consumer M6/P1b):

```csharp
namespace Confluent.Kafka.Producer;   // §2: Java's org.apache.kafka.clients.producer; KafkaException
                                      // and AsyncKafkaFuture are in Confluent.Kafka.Common

public sealed class ProducerRecord<TKey, TValue> {   // Java `ProducerRecord<K,V>`; getters are Java's methods
    public string Topic();
    public int? Partition();                     // null = let the producer choose
    public long? Timestamp();                    // null = producer stamps it
    public TKey? Key();                          // null (ref) = no key; three-state via the serializer (§4)
    public TValue? Value();                      // null (ref) = tombstone; three-state via the serializer (§4)
    public IHeaders Headers();                   // the record's own headers; read-only once a KafkaProducer sends it
    public ProducerRecord(string topic, int? partition, long? timestamp, TKey? key, TValue? value,
        IEnumerable<IHeader>? headers);          // Java's checks, topic → timestamp → partition
    public ProducerRecord(string topic, int? partition, long? timestamp, TKey? key, TValue? value);
    public ProducerRecord(string topic, int? partition, TKey? key, TValue? value, IEnumerable<IHeader>? headers);
    public ProducerRecord(string topic, int? partition, TKey? key, TValue? value);
    public ProducerRecord(string topic, TKey? key, TValue? value);
    public ProducerRecord(string topic, TValue? value);   // Java's six, key before value; no optional parameters
    // Equals, GetHashCode and ToString are Java's (topic, partition, headers, key, value, timestamp)
}

public sealed class RecordMetadata {            // NON-generic (no K/V on the ack); getters are Java's methods
    public const int UNKNOWN_PARTITION = -1;
    public RecordMetadata(TopicPartition? topicPartition, long baseOffset, int batchIndex, long timestamp,
        int serializedKeySize, int serializedValueSize);   // Java's; offset = baseOffset + batchIndex unless -1
    public bool HasOffset();
    public long Offset();
    public bool HasTimestamp();
    public long Timestamp();
    public int SerializedKeySize();
    public int SerializedValueSize();
    public string Topic();
    public int Partition();
}

public class KafkaException : Exception {        // Java's; the base of the generated Kafka classes (§2, ffi §A5)
    internal int Code { get; }                   // the class's C id, -1 for a bare KafkaException; no IsRetriable:
}                                                // the class is the category (`catch (RetriableException)`)

public interface ICallback {              // Java `Callback` (producer); M14/P1 — see §4
    // SYNC `void`, like Java's onCompletion. `metadata` is NON-nullable (Java's user callback never
    // sees null — the -1 placeholder is substituted on failure); `exception` null == success.
    // `exception` is the class of the error's id (ffi §A5), or the same instance a user callback
    // or a serializer (its `ApiException`, below) threw.
    void OnCompletion(RecordMetadata metadata, Exception? exception);
}

public interface IAsyncCallback {          // Java `Callback`, async form (M19/P1)
    // On IAsyncProducer only. Called on the pump thread; the pump does not wait for the Task.
    // Every later completion of the producer waits until this Task ends; the record's future completes then.
    Task OnCompletion(RecordMetadata metadata, Exception? exception);
}

public interface IAsyncProducer<TKey, TValue> : IAsyncDisposable, IDisposable {   // Java `Producer<K,V>`
    // method names mirror Java — no `Async` suffix; the interface carries the async distinction
    // outer = the handover (Java's send blocking; completes at the core's handover cb, never parks a thread); inner = the Future —
    // AsyncKafkaFuture<RecordMetadata>, an abstract class whose Get() is the delivery Task (M11/P3.6, M25/P3)
    ValueTask<AsyncKafkaFuture<RecordMetadata>> Send(ProducerRecord<TKey, TValue> record, CancellationToken cancellationToken = default);
    // Java's SECOND send signature — send(record, Callback) STILL returns the Future, so the callback
    // is an ADDITIONAL parameter, not an alternative (M11/P8 D-6 shape: declared identically on both
    // producer interfaces, no shared base). Fires on the producer's completion thread, before the record's future completes (§4);
    // AsyncKafkaProducer runs it for a serializer's ApiException: inside Send, on the caller's thread, or, behind an
    // awaited serializer, on the thread that ended the serialization (§3).
    ValueTask<AsyncKafkaFuture<RecordMetadata>> Send(ProducerRecord<TKey, TValue> record, ICallback? callback,
        CancellationToken cancellationToken = default);
    // Java has no async callback; Python's async producer takes an `async def` one (M19/P1).
    ValueTask<AsyncKafkaFuture<RecordMetadata>> Send(ProducerRecord<TKey, TValue> record, IAsyncCallback? callback,
        CancellationToken cancellationToken = default);
    Task Flush(CancellationToken cancellationToken = default);
    Task Close(CancellationToken cancellationToken = default);
    Task Close(TimeSpan timeout, CancellationToken cancellationToken = default);   // Java close(Duration) (M19/P1)
    Task<IReadOnlyList<PartitionInfo>> PartitionsFor(string topic, CancellationToken cancellationToken = default);
    IReadOnlyDictionary<MetricName, IMetric> Metrics();   // Java metrics() — NON-blocking, so it stays SYNC (M11/P8)
    // Java's five transaction methods (§4 Producer transactions); each async form waits on its _cb twin
    Task InitTransactions(CancellationToken cancellationToken = default);
    Task BeginTransaction(CancellationToken cancellationToken = default);   // a Task, as Python's async begin_transaction
    Task SendOffsetsToTransaction(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        IConsumerGroupMetadata groupMetadata, CancellationToken cancellationToken = default);
    Task CommitTransaction(CancellationToken cancellationToken = default);
    Task AbortTransaction(CancellationToken cancellationToken = default);
}

public abstract class AsyncKafkaFuture<T> : AsyncKafkaFuture {   // Java java.util.concurrent.Future<T> (producer send) — M11/P3.6, M25/P3
    public new abstract Task<T> Get();   // + Java's other KafkaFuture members (§4 Futures); default(...) is null
}

// The sync `IProducer<TKey,TValue>` (sync mirror) is **shipped** (M11/P4), generic-only (M11/P5):
// KafkaFuture<RecordMetadata> Send(ProducerRecord<TKey,TValue>) returns once the record is registered (the blocking `send_with_callback`; it blocks only while
// the core waits for metadata or for buffer.memory, ≤ max.block.ms); future.Get() = Java send(record).get() (M11/P4.2);
// KafkaFuture<RecordMetadata> Send(ProducerRecord<TKey,TValue>, ICallback?) — Java's second send
// signature, the callback fired on the producer's completion thread (`confluent-kafka-producer-completion`) before Get() returns
// (KafkaProducer: inside Send, on the caller's thread, for a serializer's ApiException, §3); void Flush() /
// Close(); void Close(TimeSpan) (M19/P1); IReadOnlyList<PartitionInfo> PartitionsFor(string);
// IReadOnlyDictionary<MetricName, IMetric> Metrics() (M11/P8); void InitTransactions() / BeginTransaction() /
// SendOffsetsToTransaction(offsets, groupMetadata) / CommitTransaction() / AbortTransaction(), each waiting on its
// _cb twin (§4 Producer transactions). Real + mock: KafkaProducer / MockProducer.
// `Metrics()` and the callback-taking `Send` are declared IDENTICALLY on both producer interfaces —
// there is deliberately **no** `IProducerCommon` for them (M11/P8 decision D-6; the asymmetry with the
// consumer's `IConsumerCommon` is recorded rather than typed away). Both are **public-API additions**
// (breaking for an external implementer of either interface) — acceptable pre-publish.

// Real clients are built by Create — Java KafkaProducer(Map) and KafkaProducer(Map, Serializer<K>, Serializer<V>);
// there is no public constructor and no (Properties) form. A null serializer is built from the function under its
// configuration key and configured; each serializer is disposed at the producer's teardown (§4 Serializers).
public sealed class AsyncKafkaProducer<TKey, TValue> : IAsyncProducer<TKey, TValue> {
    public static Task<AsyncKafkaProducer<TKey, TValue>> Create(
        IReadOnlyDictionary<string, object?> configs, CancellationToken cancellationToken = default);
    public static Task<AsyncKafkaProducer<TKey, TValue>> Create(IReadOnlyDictionary<string, object?> configs,
        IAsyncSerializer<TKey>? keySerializer, IAsyncSerializer<TValue>? valueSerializer,
        CancellationToken cancellationToken = default);   // typed values, §4 Config
}

public sealed class AsyncMockProducer<TKey, TValue> : IAsyncProducer<TKey, TValue> {   // Java `MockProducer<K,V>`
    // Mock TAKES the serializers — Java-faithful (MockProducer.java takes Serializer<K>/Serializer<V>
    // and serializes records into its history); UNLIKE the consumer, where mock-takes-deserializers is
    // a deviation. Send serializes K/V → bytes exactly like the real client (§4).
    public AsyncMockProducer(IAsyncSerializer<TKey> keySerializer, IAsyncSerializer<TValue> valueSerializer);  // autoComplete true
    public AsyncMockProducer(bool autoComplete, IAsyncSerializer<TKey> keySerializer,
        IAsyncSerializer<TValue> valueSerializer);   // Java's (boolean, Partitioner, Serializer, Serializer), no partitioner
    public bool CompleteNext();
    public bool ErrorNext(Exception e);   // Java errorNext(RuntimeException); the callback sees this instance, Get an ExecutionException around it
    public int HistoryCount();                  // .NET-only: history() needs typed records, the ABI's hold bytes
    public void Clear();
    // Java's transaction controls (§4 Producer transactions); MockProducer has the same members
    // Java's public fields initTransactionException, …: a setter each, named after the field (§3 Java names, rule 5)
    public void InitTransactionException(Exception? initTransactionException);   // Java's field is a RuntimeException; null clears
    public void BeginTransactionException(Exception? beginTransactionException);
    public void SendOffsetsToTransactionException(Exception? sendOffsetsToTransactionException);
    public void CommitTransactionException(Exception? commitTransactionException);
    public void AbortTransactionException(Exception? abortTransactionException);
    public void SendException(Exception? sendException);
    public void FlushException(Exception? flushException);                 // also fails CommitTransaction / AbortTransaction
    public void PartitionsForException(Exception? partitionsForException);
    public void CloseException(Exception? closeException);                 // Close throws it and leaves the producer open
    public void FenceProducer();
    public bool Closed();                   // Java closed(), read from the binding's state
    public bool TransactionInitialized();   // Java transactionInitialized(), and likewise below
    public bool TransactionInFlight();
    public bool TransactionCommitted();
    public bool TransactionAborted();
    public bool Flushed();
    public bool SentOffsets();
    public long CommitCount();
    public IReadOnlyList<IReadOnlyDictionary<string, IReadOnlyDictionary<TopicPartition, OffsetAndMetadata>>>
        ConsumerGroupOffsetsHistory();                                       // METHOD: a fresh copy per call
    public IReadOnlyDictionary<string, IReadOnlyDictionary<TopicPartition, OffsetAndMetadata>> UncommittedOffsets();
}
```

**Clipped to today's ABI.** The sketch is the *producer* surface the current ABI
can back — it omits Java members the ABI doesn't expose yet (`metrics()` is **no
longer** among them: it shipped in M11/P8 as a Mode-A port over the already-present
`kafka_producer_Producer_metrics` + `kafka_producer_MetricMap_*` family; and
`send(record, Callback)` now goes through the ABI's per-record `Callback_t`, ffi §A6, decision 10;
`ProducerRecord.headers()` shipped in M21/P2): `MockProducer.history()` and `MockProducer.uncommittedRecords()`.
Java returns the records as they were sent, typed `ProducerRecord<K, V>`. The ABI returns the records too
(`kafka_producer_MockProducer_history` / `_uncommitted_records`, a `kafka_List_t` of `ProducerRecord_t *`), but
serialized: their key and value are bytes, and the mock takes serializers, not deserializers, so the binding
cannot give back `TKey` / `TValue`. Python's mock is pure Python and keeps the typed records itself. The
.NET-only `HistoryCount()` reads the size of that list. Add both when the binding can give back typed records.

**The typed serialize path (M11/P5).** `Send` serializes `TKey`/`TValue` → bytes in
the binding, **above** the bytes-based native producer and **before** the P/Invoke
(no serializer callback through the ABI, `CLAUDE.md §11`; the per-record `Callback_t` is the
delivery callback, not a serde, ffi §A6); the serialized bytes and the record's sealed headers flow into the record that
`ProducerRecord_with_options` builds through the OptionsBuilder, for every record, as Python's
binding builds it (ledger 300; an internal `SerializedProducerRecord` carrier). Three decisions:

  - **Invoke-on-null (Java-faithful).** The serializer is **always invoked**, even for
    a `null` `TKey`/`TValue` (Java `KafkaProducer.doSend` calls `serialize(topic, …,
    record.key())` unconditionally); its `ReadOnlyMemory<byte>?` return drives the
    wire sentinel — `null` → absent (no key / tombstone), empty → present-empty,
    non-empty → present.
    This is the **intentional inverse** of the consumer's not-invoked short-circuit
    (which is *forced* — you cannot hand a deserializer a null span; the producer is
    not forced, so short-circuiting would diverge from Java).
  - **A serializer's throw, as Java's `doSend`, on `KafkaProducer` / `AsyncKafkaProducer`.**
    Serialize runs pre-native, on the caller's thread for the sync `Send` and for an async `Send` whose two serializers
    are built-ins (`AsyncStringSerializer` and the other `Async` classes). Only an `InvalidCastException` (Java's
    `ClassCastException`) is wrapped, in a `SerializationException` "Can't convert key of
    class <key type> to class <serializer type> specified as the key serializer" (the value
    likewise; a null key prints `null`), thrown **synchronously** (the async `Send` throws
    before returning the `Task`). A serializer's `ApiException` is not thrown: as Java's
    `doSend` and the core's `handle_api_error` do for the callback and the future, the
    callback runs once, inside `Send` on the caller's thread, with placeholder metadata (offset
    -1) and the exception, before the failed future is returned (on `IAsyncProducer` the first
    stage completes); nothing crosses the ABI. The core never sees the error, so the binding
    cannot run Java's `maybeTransitionToErrorState`: a serializer that throws one of Java's
    fatal producer classes (`ProducerFencedException`, …) does not make the producer fatal, as
    in Python. On a transactional producer that leaves the transaction open where Java's
    producer would refuse every later call; fixing it needs a core hook that moves the producer
    into an error state *(recorded deviation, as Python's)*. Any other exception
    is rethrown unchanged. *(Python's `send()` raises every serializer error.)* The mocks
    rethrow every serializer exception unchanged, with no callback and no history entry, as
    Java's `MockProducer` does (it calls its serializers with no `try`), and as the core's and
    Python's mocks do. An async producer given any other serializer awaits the key serializer, then the
    value serializer (M23/P7), so every exception from there on ends `Send`'s first stage instead of being
    thrown, the wrapped `SerializationException` and a mock's unchanged exception included; only an
    `ArgumentNullException` and the `IllegalStateException` of a producer closed before the call are still
    thrown by `Send`. A serializer's `ApiException` on `AsyncKafkaProducer` still goes to the callback and a
    failed future, the callback running on the thread that ended the serialization (`IAsyncProducer`).
    Contrast the consumer's deserialize wrap, which is Java's `RecordDeserializationException`.
  - **Mock-takes-serializers is Java-faithful.** Java's `MockProducer` takes
    `Serializer<K>/Serializer<V>` and serializes into its history, so the mock ctors
    take serializers too (`(autoComplete, keySer, valueSer)`, Java's order without the partitioner, and
    `(keySer, valueSer)` with `autoComplete` true) — **unlike** the consumer, where mock-takes-deserializers
    was a deviation.

**Consumer** follows the identical pattern — the Java surface in C# idiom. Its C
ABI has **landed**, so it's a **Mode A** build (§6.2); the receive-path key/value
ownership decision is §6.4. The surface is **generic-only** (M6/P1b — Java's single
`Consumer<K,V>`, no bytes sibling; bytes users write `<byte[], byte[]>` +
`Serdes.ByteArray()`), clipped to today's ABI:

```csharp
public sealed class ConsumerRecord<TKey, TValue> {  // Java `ConsumerRecord<K,V>`; getters are Java's methods
    public string Topic();
    public int Partition();
    public long Offset();
    public long Timestamp();
    public TimestampType TimestampType();
    public TKey? Key();          // deserialized (span → T); default(TKey) if absent (deser NOT called — decision C)
    public TValue? Value();      // deserialized (span → T); default(TValue) if absent (deser NOT called — decision C)
    public IHeaders Headers();   // the record's own, writable headers
}

public sealed class ConsumerRecords<TKey, TValue>          // Java `ConsumerRecords<K,V>`
    : IReadOnlyCollection<ConsumerRecord<TKey, TValue>> {
    public static readonly ConsumerRecords<TKey, TValue> EMPTY;   // one per closed generic type
    public ConsumerRecords(IReadOnlyDictionary<TopicPartition, IReadOnlyList<ConsumerRecord<TKey, TValue>>> records,
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> nextOffsets);   // both copied
    public IReadOnlyList<ConsumerRecord<TKey, TValue>> Records(TopicPartition partition);
    public IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> NextOffsets();   // the core's, read before the batch is freed
    public IEnumerable<ConsumerRecord<TKey, TValue>> Records(string topic);
    public IReadOnlyCollection<TopicPartition> Partitions();
    public int Count();                                    // Java's count(); IReadOnlyCollection<T>.Count is explicit
    public bool IsEmpty();
    public static ConsumerRecords<TKey, TValue> Empty();
}

public interface IConsumerCommon {               // shared sync surface (IAsyncConsumer + IConsumer)
    void Wakeup();                                // interrupt a blocked poll — one-shot (idiom map)
    IConsumerGroupMetadata GroupMetadata();        // no group.id → InvalidGroupIdException (24), Java's message (ledger 105)

    // non-blocking / instantaneous in Java → stays sync (idiom map; consumer-threading §1).
    // Java's methods, as every Java getter is: each returns a fresh owned snapshot per call.
    // Java returns a Set; IReadOnlySet post-dates netstandard2.0 → collection.
    IReadOnlyCollection<TopicPartition> Assignment();
    IReadOnlyCollection<string> Subscription();
    IReadOnlyCollection<TopicPartition> Paused();
    void EnforceRebalance();                      // KIP-848 logged no-op → returns success
    void EnforceRebalance(string? reason);        // Java enforceRebalance(String); the same no-op

    // CommitAsync, Seek and CurrentLag live on each flavor's interface (decisions 13 and 22,
    // ledger 103): the async flavor returns a Task.

    // Metrics (M9/P2) — Python parity, a SHIPPED sync state read (§4). No ClientId(): Java's
    // clientId() is package-private and Python has no client_id() (ledger 102).
    IReadOnlyDictionary<MetricName, IMetric> Metrics();                        // Java Map<MetricName, ? extends Metric> metrics()

    // In-callback reentrancy (M9/P8). Java: the captured `consumer` variable inside a
    // callback — its acquire() is reentrant on the polling thread, the C ABI's guard is not.
    // Inside a callback the consumer routes its own calls to the core's handle, through the
    // internal NativeConsumerHandle (ledger 114); there is no ConsumerHandle class, as in Python.
}

// Generic-only (M6/P1b): only Poll retypes; every other member is K/V-free and inherited from the
// non-generic IConsumerCommon or restated unchanged. Bytes users write IAsyncConsumer<byte[], byte[]>.
public interface IAsyncConsumer<TKey, TValue> : IConsumerCommon, IAsyncDisposable, IDisposable {   // Java `Consumer<K,V>`
    // blocking-in-Java / callback-at-ABI → async (§4); method names mirror Java — no `Async` suffix
    Task<ConsumerRecords<TKey, TValue>> Poll(TimeSpan timeout, CancellationToken cancellationToken = default);
    Task Subscribe(IReadOnlyCollection<string> topics, CancellationToken cancellationToken = default);
    Task Subscribe(IReadOnlyCollection<string> topics, IConsumerRebalanceListener callback,   // Java subscribe(Collection, callback) — M9/P6
        CancellationToken cancellationToken = default);
    Task Subscribe(IReadOnlyCollection<string> topics, IAsyncConsumerRebalanceListener callback, CancellationToken cancellationToken = default);   // Java subscribe(Collection, callback), async listener — M19/P1
    Task Subscribe(SubscriptionPattern pattern, CancellationToken cancellationToken = default);
    Task Subscribe(SubscriptionPattern pattern, IConsumerRebalanceListener callback, CancellationToken cancellationToken = default);
    Task Subscribe(SubscriptionPattern pattern, IAsyncConsumerRebalanceListener callback, CancellationToken cancellationToken = default); // async listener, as the topics form (ledger 414)
    Task Unsubscribe(CancellationToken cancellationToken = default);
    // Java commitSync / commitSync(Map) (+ Duration overloads) — blocks in Java → Task over commit_sync*_cb (§4 note)
    Task Commit(CancellationToken cancellationToken = default);
    Task Commit(TimeSpan timeout, CancellationToken cancellationToken = default);
    Task Commit(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        CancellationToken cancellationToken = default);
    Task Commit(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets, TimeSpan timeout,
        CancellationToken cancellationToken = default);
    // Java commitAsync() / (cb) / (Map, cb) → Task over commit_async*_cb: completes when the core has accepted
    // the commit; the commit's outcome still reaches the callback (decision 13)
    Task CommitAsync(CancellationToken cancellationToken = default);
    Task CommitAsync(IOffsetCommitCallback callback, CancellationToken cancellationToken = default);
    Task CommitAsync(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        IOffsetCommitCallback? callback, CancellationToken cancellationToken = default);  // a null literal is ambiguous
        // with the IAsyncOffsetCommitCallback form: (IOffsetCommitCallback?)null is Java's commitAsync(Map, null)
    // Java commitAsync(callback) / commitAsync(Map, callback) with an async callback: Java has none;
    // Python's async consumer takes an `async def` one (M19/P1). Not on IConsumer.
    Task CommitAsync(IAsyncOffsetCommitCallback callback, CancellationToken cancellationToken = default);
    Task CommitAsync(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        IAsyncOffsetCommitCallback callback, CancellationToken cancellationToken = default);
    Task<long> Position(TopicPartition partition, CancellationToken cancellationToken = default);
    Task<long> Position(TopicPartition partition, TimeSpan timeout, CancellationToken cancellationToken = default);
    // + a TimeSpan overload of Committed, PartitionsFor, ListTopics, OffsetsForTimes, BeginningOffsets and
    //   EndOffsets, over the *_with_timeout_cb forms (decision 22); every TimeSpan: negative → IllegalArgumentException
    // Java seek — blocks in Java → Task over seek_*_cb (decision 22)
    Task Seek(TopicPartition partition, long offset, CancellationToken cancellationToken = default);
    Task Seek(TopicPartition partition, OffsetAndMetadata offsetAndMetadata,
        CancellationToken cancellationToken = default);
    // Java currentLag — blocks in Java → Task over current_lag_cb; empty → null (ledger 103). Not wakeable:
    //   a cancel sends no Wakeup(); the Task ends with OperationCanceledException once the lag call has ended
    Task<long?> CurrentLag(TopicPartition topicPartition, CancellationToken cancellationToken = default);
    Task Close(CancellationToken cancellationToken = default);                        // Java close()
    Task Close(CloseOptions options, CancellationToken cancellationToken = default);  // Java close(CloseOptions), close_with_options_cb

    // Assignment() / Subscription() / Paused() / EnforceRebalance() / Wakeup() /
    // GroupMetadata() / Metrics() live on IConsumerCommon (non-blocking → stays sync)
}

public sealed class AsyncKafkaConsumer<TKey, TValue> : IAsyncConsumer<TKey, TValue> {   // Java `KafkaConsumer` (KIP-848)
    // Java KafkaConsumer(Map) and KafkaConsumer(Map, Deserializer<K>, Deserializer<V>); no public constructor.
    public static Task<AsyncKafkaConsumer<TKey, TValue>> Create(
        IReadOnlyDictionary<string, object?> configs, CancellationToken cancellationToken = default);
    public static Task<AsyncKafkaConsumer<TKey, TValue>> Create(IReadOnlyDictionary<string, object?> configs,
        IAsyncDeserializer<TKey>? keyDeserializer, IAsyncDeserializer<TValue>? valueDeserializer,
        CancellationToken cancellationToken = default);   // typed values, §4 Config
}

public sealed class AsyncMockConsumer<TKey, TValue> : IAsyncConsumer<TKey, TValue> {    // Java `MockConsumer`
    // Java's shape: no deserializers, typed records (ledger 626, 627). Mock helpers are inherent, not on
    // IAsyncConsumer.
    public AsyncMockConsumer(string offsetResetStrategy);   // null: IllegalArgumentException, as Java's MockConsumer(String)
    public void AddRecord(ConsumerRecord<TKey, TValue> record);   // Java MockConsumer.addRecord
    public Task Rebalance(IReadOnlyCollection<TopicPartition> newAssignment,
        CancellationToken cancellationToken = default);    // Java MockConsumer.rebalance, rebalance_cb (ledger 48)
    public Task LosePartitions(IReadOnlyCollection<TopicPartition> partitionsLost,
        CancellationToken cancellationToken = default);    // lose_partitions_cb (ledger 48)
    public void SetPollException(KafkaException? exception);                     // Java setPollException (decision 15); null clears
}

// The sync `IConsumer` (blocking mirror of `IAsyncConsumer`) is **shipped** — the most
// Java-faithful surface (Java's `Consumer` is synchronous), a sibling of the async trio over the
// SAME native consumer (not a wrapper). Generic-only (M6/P1b), no `CancellationToken` (interruption is
// `Wakeup()` only), with `Close()` and `Close(CloseOptions)`. Each sync method calls the blocking C
// ABI form directly (block_on inside the Rust core's runtime — NOT sync-over-async, §4); each first
// drains __execute_callbacks once, and listener and commit callbacks run inline on the caller
// (decision 27; ffi §B1). Grown in two sub-phases: the core loop (M5/P8a) + the query family
// (`Committed` / `OffsetsForTimes` / `BeginningOffsets` / `EndOffsets` / `PartitionsFor` /
// `ListTopics`, added additively in M5/P8b).
// KafkaConsumer<K,V> mirrors AsyncKafkaConsumer<K,V>'s Create; MockConsumer<K,V> has
// MockConsumer(string offsetResetStrategy) and AddRecord(ConsumerRecord<TKey, TValue> record), as the async mock.
public interface IConsumer<TKey, TValue> : IConsumerCommon, IDisposable {   // Java `Consumer<K,V>` (synchronous)
    ConsumerRecords<TKey, TValue> Poll(TimeSpan timeout);      // blocks; Wakeup() interrupts (one-shot)
    void Subscribe(IReadOnlyCollection<string> topics);
    void Subscribe(IReadOnlyCollection<string> topics, IConsumerRebalanceListener callback); // M9/P6
    void Subscribe(SubscriptionPattern pattern);
    void Subscribe(SubscriptionPattern pattern, IConsumerRebalanceListener callback);
    void Unsubscribe();
    void Assign(IReadOnlyCollection<TopicPartition> partitions);
    void Pause(IReadOnlyCollection<TopicPartition> partitions);
    void Resume(IReadOnlyCollection<TopicPartition> partitions);
    void SeekToBeginning(IReadOnlyCollection<TopicPartition> partitions);
    void SeekToEnd(IReadOnlyCollection<TopicPartition> partitions);
    long Position(TopicPartition partition);
    long Position(TopicPartition partition, TimeSpan timeout);              // Java position(tp, Duration)
    void Commit();                                                         // Java commitSync (confirming)
    void Commit(TimeSpan timeout);                                         // Java commitSync(Duration)
    void Commit(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets);
    void Commit(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets, TimeSpan timeout);
    // Java commitAsync — returns once the commit is started; the outcome reaches the callback (decision 13)
    void CommitAsync();
    void CommitAsync(IOffsetCommitCallback callback);
    void CommitAsync(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        IOffsetCommitCallback? callback);                                  // null callback = Java's commitAsync(Map, null)
    void Seek(TopicPartition partition, long offset);                      // Java seek(tp, long) — blocking form
    void Seek(TopicPartition partition, OffsetAndMetadata offsetAndMetadata);
    long? CurrentLag(TopicPartition topicPartition);                       // Java currentLag(tp) — blocking form; empty → null (ledger 103)
    // ---- query family (M5/P8b) — blocks; returns the owned result directly; each has a TimeSpan overload (decision 22) ----
    IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> Committed(IReadOnlyCollection<TopicPartition> partitions);
    IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> Committed(IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout);
    IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp> OffsetsForTimes(IReadOnlyDictionary<TopicPartition, long> timestampsToSearch);
    IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp> OffsetsForTimes(IReadOnlyDictionary<TopicPartition, long> timestampsToSearch, TimeSpan timeout);
    IReadOnlyDictionary<TopicPartition, long> BeginningOffsets(IReadOnlyCollection<TopicPartition> partitions);
    IReadOnlyDictionary<TopicPartition, long> BeginningOffsets(IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout);
    IReadOnlyDictionary<TopicPartition, long> EndOffsets(IReadOnlyCollection<TopicPartition> partitions);
    IReadOnlyDictionary<TopicPartition, long> EndOffsets(IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout);
    IReadOnlyList<PartitionInfo> PartitionsFor(string topic);
    IReadOnlyList<PartitionInfo> PartitionsFor(string topic, TimeSpan timeout);
    IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>> ListTopics();
    IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>> ListTopics(TimeSpan timeout);
    // every TimeSpan overload: negative → IllegalArgumentException, Zero valid (ffi §B5)
    void Close();                                                          // Java close()
    void Close(CloseOptions options);                                      // Java close(CloseOptions), close_with_options
    // Wakeup() / Assignment() / Subscription() / Paused() / GroupMetadata() / EnforceRebalance() /
    // Metrics() comes from IConsumerCommon.
}

public sealed class KafkaConsumer<TKey, TValue> : IConsumer<TKey, TValue> {   // Java `KafkaConsumer` (KIP-848), synchronous
    // Java KafkaConsumer(Map) and KafkaConsumer(Map, Deserializer<K>, Deserializer<V>); no public constructor.
    public static KafkaConsumer<TKey, TValue> Create(IReadOnlyDictionary<string, object?> configs);
    public static KafkaConsumer<TKey, TValue> Create(IReadOnlyDictionary<string, object?> configs,
        IDeserializer<TKey>? keyDeserializer, IDeserializer<TValue>? valueDeserializer);   // typed values, §4 Config
}

public sealed class MockConsumer<TKey, TValue> : IConsumer<TKey, TValue> {    // Java `MockConsumer`, synchronous
    public MockConsumer(string offsetResetStrategy);   // null: IllegalArgumentException, as Java's MockConsumer(String)
    public void AddRecord(ConsumerRecord<TKey, TValue> record);   // Java MockConsumer.addRecord — inherent
    public void Rebalance(IReadOnlyCollection<TopicPartition> newAssignment);  // Java MockConsumer.rebalance — inherent (M9/P6)
    public void LosePartitions(IReadOnlyCollection<TopicPartition> partitionsLost);  // Java MockConsumer.losePartitions — inherent
    public void SetPollException(KafkaException? exception);                     // Java setPollException (decision 15); null clears
}

namespace Confluent.Kafka.Consumer;                       // Consumer/SubscriptionPattern.cs
public sealed class SubscriptionPattern {                 // Java SubscriptionPattern
    public SubscriptionPattern(string pattern);           // stores the argument as given, null too
    public string Pattern();                              // a method (CKRDA0013 rule 2)
    public override bool Equals(object? obj);             // ordinal, null-safe
    public override int GetHashCode();                    // a null pattern throws ArgumentNullException (ledger 419)
    public override string ToString();                    // the pattern; "null" for a null pattern (ledger 413)
}
```

**Clipped to today's ABI**, like the producer — the fuller Java surface lands as
each piece is wired (async/sync split per the idiom map). Already wired:
`Assign`/`SeekToBeginning`/`SeekToEnd`/`Pause`/`Resume`/`Position`/`Committed`/
`BeginningOffsets`/`EndOffsets`/`OffsetsForTimes` (M4/M5), plus
`PartitionsFor`/`ListTopics` (M5/P5, with the nested public value types
`PartitionInfo`/`Node`), with the public value types
`OffsetAndMetadata`/`OffsetAndTimestamp` (M5/P4), plus the commit family
`Commit`/`Commit(offsets)`/`CommitAsync` (M5/P6, with the public
`OffsetAndMetadata` constructor), plus `Seek(tp, long)` /
`Seek(tp, OffsetAndMetadata)` + `CurrentLag` (M5/P7; since M19/P1 on each flavor's
interface, a `Task` on `IAsyncConsumer`: decision 22, ledger 103). The **typed generic
`Consumer<K,V>`** is now **shipped** (M6/P1b — generic-only conversion + the zero-copy
typed poll; see §4), plus the **rebalance listener** — `IConsumerRebalanceListener`
(+ `IConsumerRebalanceListenerWithPartitionsLost`, M23/P5), the `Subscribe(topics, callback)` overload on
both interfaces, and `MockConsumer`'s inherent `Rebalance(newAssignment)` driver and
`AsyncMockConsumer`'s awaitable one (M9/P6; see the §4 listener row), and its async form
`IAsyncConsumerRebalanceListener` (+ `IAsyncConsumerRebalanceListenerWithPartitionsLost`, M23/P5) on
`IAsyncConsumer` (M19/P1), plus pattern subscribe
(`Subscribe(SubscriptionPattern[, listener])`, M23/P2), plus the **offset-commit
callback** — `IOffsetCommitCallback` and the two callback-taking `CommitAsync` overloads,
on each flavor's interface since decision 13 (M9/P7; see the §4 commit-callback row), and its
async form `IAsyncOffsetCommitCallback` on `IAsyncConsumer` (M19/P1), plus **in-callback
reentrancy**: a consumer call made inside a callback goes through the core's handle, by the
internal `NativeConsumerHandle` (M9/P8, ledger 114; see the §4 reentrancy row). That closes the **consumer's**
callback-parity work: a listener or commit callback can now call back into its own
consumer, which is what Java gets for free. (The **producer's** half — Java's
`send(record, Callback)` — closed later, in M14/P1; see the §4 delivery-callback
divergence. This sentence used to read "the callback-parity work" unqualified, which
was true of the consumer only.) The deserializers get the headers through
`IDeserializerWithHeaders<T>` (M23/P3, §4 **Serializers**); each `ConsumerRecord`'s `Headers()` is its
own, writable `RecordHeaders` (ledger 293). ⚠ The typed **producer** is **no longer** deferred — it shipped in
M11/P5 (generic-only, see the producer sketch above); this line said otherwise until
M14/P1 corrected it, and the producer completion model (§A7) turned out not to gate it.
Not offered, the C ABI having no entry point for them: Java's `clientInstanceId(Duration)`,
`registerMetricForSubscription(KafkaMetric)` and `unregisterMetricFromSubscription(KafkaMetric)`
(KIP-714), which the Rust core does not translate yet; the XML docs of `IConsumer` and
`IAsyncConsumer` say so. Goes when the C ABI has them.
`Metrics()` on the real consumers lacks Java's network and app-info metrics: the connection, request
and I/O metrics Java's `Selector` adds to `consumer-metrics` (`connection-count`, `request-total`,
...), the per-node `consumer-node-metrics` group, and the `app-info` group (`version`, `commit-id`,
`start-time-ms`). The core's `Selector` registers no metrics yet and nothing in the core registers
Java's `AppInfoParser` metrics, so the binding cannot report them; the XML doc of `Metrics()` says
so. Goes when the core registers them.

The **admin client** shipped in M15 as `IAdmin` (`KafkaAdminClient` /
`MockAdminClient`), a Mode A port over the `kafka_admin_*` ABI; its decisions are in
`design/current/STATUS.md`. Since M15/P14 it ships in two flavours over one internal core:
sync `IAdmin` (`KafkaAdminClient` / `MockAdminClient`; Results hold `KafkaFuture` /
`KafkaFuture<T>`) and async `IAsyncAdmin` (`AsyncKafkaAdminClient` / `AsyncMockAdminClient`;
`Async*Result` types hold `AsyncKafkaFuture` / `AsyncKafkaFuture<T>`). Since M19/P1 that core is
on the uniform C FFI: each future is its flavour's engine (`KafkaFutureImpl` or `AsyncKafkaFutureImpl`)
over an eager `get_cb` (`ffi-marshalling.md` §C1). `MockAdminClient` and `AsyncMockAdminClient` have Java's two
constructors, `()` and `(brokers, controller)`, and Java's nested `Builder`, over
`kafka_admin_MockAdminClient_Builder_*` (ledger 106). Their `Close` does nothing, as Java's mock
(decision 21).

**Serdes** — the (de)serialization foundation (M6/P1a), the Java
`Serializer<T>` / `Deserializer<T>` / `Serde<T>` shape in C# over the bytes-only ABI
(a pure managed, binding-/user-layer concern, §4). `IDeserializer<T>` is **consumed by
P1b's typed consumers**; `ISerializer<T>` is **now consumed by the shipped typed producer (M11/P5)**:

```csharp
public interface ISerializer<T> {
    ReadOnlyMemory<byte>? Serialize(string topic, T? data);           // Java Serializer<T>.serialize(String, T)
}
public interface IDeserializer<T> {
    T? Deserialize(string topic, ReadOnlySpan<byte> data);            // Java Deserializer<T>.deserialize — sync, span
}
public interface ISerde<T> : IDisposable {                            // Java Serde<T> extends Closeable
    ISerializer<T> Serializer();
    IDeserializer<T> Deserializer();
}
// Java's defaults (rule 10): ISerializerWithHeaders<T>, IDeserializerWithHeaders<T>, ISerializerWithConfigure<T>,
// IDeserializerWithConfigure<T>, ISerdeWithConfigure<T>, with SerializerExtensions, DeserializerExtensions, SerdeExtensions.

// The async serdes (M23/P7, split as the sync ones in M23/P10), taken by the async clients only:
public interface IAsyncSerializer<T> {
    ValueTask<ReadOnlyMemory<byte>?> Serialize(string topic, T? data,
        CancellationToken cancellationToken = default);                // Java serialize(String, T)
}
public interface IAsyncSerializerWithHeaders<T> : IAsyncSerializer<T> {
    ValueTask<ReadOnlyMemory<byte>?> Serialize(string topic, IHeaders headers, T? data,
        CancellationToken cancellationToken = default);                // Java serialize(String, Headers, T)
}
public interface IAsyncDeserializer<T> {
    ValueTask<T?> Deserialize(string topic, ReadOnlyMemory<byte> data,
        CancellationToken cancellationToken = default);                // Java deserialize(String, byte[])
}
public interface IAsyncDeserializerWithHeaders<T> : IAsyncDeserializer<T> {
    ValueTask<T?> Deserialize(string topic, IHeaders headers, ReadOnlyMemory<byte> data,
        CancellationToken cancellationToken = default);                // Java deserialize(String, Headers, ByteBuffer)
}
public interface IAsyncDeserializerWithRetention<T> : IAsyncDeserializerWithHeaders<T> { }   // data may be kept (§6.4)
// IAsyncSerializerWithConfigure<T>, IAsyncDeserializerWithConfigure<T>, with AsyncSerializerExtensions and
// AsyncDeserializerExtensions running Java's defaults; each built-in has an Async<Name>Serializer / Async<Name>Deserializer.

public static class Serdes {     // Java `Serdes`: a new serde per call, Java wire-format parity
    public class WrapperSerde<T> : ISerdeWithConfigure<T> { … }       // Java Serdes.WrapperSerde: one pair, configured and disposed together
    public sealed class StringSerde : WrapperSerde<string> { … }      // and one nested serde per built-in
    public static ISerde<string>  String();      // UTF-8 unless configured (Java's encoding keys)
    public static ISerde<byte[]>  ByteArray();
    public static ISerde<short?>  Short();
    public static ISerde<int?>    Integer();
    public static ISerde<long?>   Long();
    public static ISerde<float?>  Float();
    public static ISerde<double?> Double();
    public static ISerde<bool?>   Boolean();
    public static ISerde<Guid?>   UUID();        // ⚠ UUID.toString() as text, NOT 16 raw bytes
    public static ISerde<ReadOnlyMemory<byte>?> ReadOnlyMemory();   // the deserializer's memory form does not copy (§6.4)
    public static ISerde<object?> Void();        // the deserializer throws for any data, as Java's
    public static ISerde<T> SerdeFrom<T>();
    public static ISerde<T> SerdeFrom<T>(ISerializer<T> serializer, IDeserializer<T> deserializer);
}
// Each built-in has its public, sealed Java class: StringSerializer, StringDeserializer, LongSerializer, …

public class SerializationException : KafkaException { }  // generated (§4 Error granularity); serdes throw it on malformed input
```

Deliberate deviations, recorded (§4 decision-point latitude; consumer-threading §28 style):

- **`IDeserializer<T>` is sync + `ReadOnlySpan<byte>`**, not Java's `byte[]` — the §6.4 / §27
  zero-copy lock. A `byte[]` param forces a per-record copy; the `ref struct` span borrows the
  native fetch slice in place and provably can't outlive the batch (can't be stored/boxed/
  awaited/sent). Sync because a span can't cross an `await` and serde is CPU-bound — also
  Java-faithful (`Deserializer<T>` is sync).
- **Headers.** Java's headers overloads are rule 10's: `ISerializerWithHeaders<T>` and `IDeserializerWithHeaders<T>`,
  with extension methods running Java's default; the headers forms take `IHeaders`, as Java's take `Headers`. The client
  tests the type once, at construction. `KafkaProducer` and `AsyncKafkaProducer` pass the record's own `RecordHeaders`,
  writable during the call and sealed after it; the mock producers pass a new, empty `RecordHeaders` to each call and
  drop it, as Java's `MockProducer` does on its empty cluster; the consumers pass the record's own. Java's two
  deserializer overloads are one span form.
- **Async serdes (M23/P7, ledger 536, 538, 539; split in M23/P10).** They have Java's two forms each, as the sync
  ones (rule 10): `IAsyncSerializer<T>` has `serialize(String, T)` and `IAsyncSerializerWithHeaders<T>` adds
  `serialize(String, Headers, T)`; `IAsyncDeserializer<T>` has `deserialize(String, byte[])` over a
  `ReadOnlyMemory<byte>` and `IAsyncDeserializerWithHeaders<T>` adds the headers form. Each method ends with
  `CancellationToken cancellationToken = default` and returns a `ValueTask`. `AsyncSerializerExtensions.Serialize`
  and `AsyncDeserializerExtensions.Deserialize` run Java's default, the headers form calling the plain one; the
  clients choose the form once, when they take the serde (`AsyncSerializerCall`, `AsyncDeserializerCall`), and
  refuse one that declares a headers form without its interface. The async clients take only these; the sync
  clients only the sync interfaces. An async deserializer's `data` is valid until its `ValueTask` completes,
  unless the class also has the marker `IAsyncDeserializerWithRetention<T> : IAsyncDeserializerWithHeaders<T>`,
  whose permission applies to the `data` of the headers form, the form the consumers call on it. Each built-in
  has an `Async<Name>Serializer` / `Async<Name>Deserializer` class that implements the forms its sync twin does
  and delegates to it; there is no public sync-to-async adapter. A configurable one implements `IAsyncSerializerWithConfigure<T>` / `IAsyncDeserializerWithConfigure<T>`,
  whose `Configure` returns a `ValueTask` and ends with `CancellationToken cancellationToken = default`
  (`AsyncSerializerExtensions.Configure` and `AsyncDeserializerExtensions.Configure` run Java's default; ledgers
  571, 572); the asynchronous `Create` awaits it on a serde it builds (§4 **Serializers**). An asynchronous
  serde is closed only through `IAsyncDisposable` (ledger 575).
- **`Serialize` returns `ReadOnlyMemory<byte>?`**, not Java's `byte[]` (M23/P1, ledger 400).
  Python's serializer may return any buffer; .NET's form of that is `ReadOnlyMemory<byte>`,
  which can be a whole array, a slice of one, or native memory behind a `MemoryManager<byte>`,
  and the producer sends it with no .NET-side copy (ffi §A4). `null` is a null key or value (a
  tombstone for the value); an empty memory is empty bytes. A `byte[]` converts by itself, but a
  null `byte[]`, and `cond ? null : array`, convert to an **empty** memory (ledger 401): the
  binding's serializers return `null` in its own `return` or as `(ReadOnlyMemory<byte>?)null`.
  The producer reads the memory until `Send` returns or throws, or, on the async producers,
  until the `ValueTask` it returns has completed (ledger 73, 402).
- **`ISerde<T>` is Java's pair.** `Serializer()` and `Deserializer()` hand out two objects; a client takes and disposes
  only the half it is given. `Serdes.WrapperSerde<T>` holds a pair, and `Serdes.SerdeFrom` builds one.
- **A Java boxed type is a C# nullable value type.** `Serdes.Long()` is a serde of `long?`, as Java's is "for nullable
  `Long`": null in, null out, and a keyless record or a tombstone is null, not `0`. A user's own deserializer of a
  non-nullable value type still gets `default(T)` for an absent field, which it is not called for (decision C).
- **Encodings.** The String and UUID classes read Java's encoding keys in `Configure` (`key.` or `value.` plus
  `serializer.encoding` / `deserializer.encoding`, then the plain `serializer.encoding` / `deserializer.encoding`), with
  Java's byte rules, for the Unicode charsets, `US-ASCII` and `ISO-8859-1`; any other name is refused *(deviation: Java accepts every
  charset. Why: no new dependency on netstandard2.0)*.
- **Messages.** A built-in's message is the one Java's consumer path throws (the `ByteBuffer` overload).

**The Java → C# idiom map** — the binding's spine. Each row: the Java construct,
its C# realization, and where the enforcing rule lives.

| Java | C# idiom | Rule / detail |
|---|---|---|
| `Future<RecordMetadata>` | `Task<RecordMetadata>`; on `IAsyncProducer.Send` wrapped as `AsyncKafkaFuture<RecordMetadata>` (an abstract class, whose engine `AsyncKafkaFutureImpl` is the future, with Java's `KafkaFuture` members, whose `Get()` returns a `Task`; a deliberate deviation so the two stages are distinguishable — M11/P3.6); on `IProducer.Send` it is `KafkaFuture<RecordMetadata>` (an abstract class, whose engine `KafkaFutureImpl` is the future, with Java's `KafkaFuture` members, whose blocking `Get()` is Java's `get()`; the name pairs with `AsyncKafkaFuture` — Java's `org.apache.kafka.common.KafkaFuture` is the Admin type, mapped to `Task<T>` — M11/P4.2). Since M15/P14 Java's Admin `KafkaFuture<T>` maps to `KafkaFuture<T>` in the sync admin Results and to `AsyncKafkaFuture<T>` in the async ones, with non-generic `KafkaFuture` / `AsyncKafkaFuture` for Java's `KafkaFuture<Void>`. This supersedes the 'mapped to `Task<T>`' note (M11/P4.2 D10). Which one a method returns: §4 Sync vs async, the M15/P14 a/b rule. Both are abstract classes since M25/P3 (§4 Futures). | the flavour's engine, `KafkaFutureImpl` or `AsyncKafkaFutureImpl` (decision 4a; M25/P3), completed on the client's drain thread — producer ffi §A7, consumer ffi §B7; admin: one per native future, completed by its eager `get_cb` delivery on the admin drain thread, ffi §C1 (decisions 5, 8) |
| `send` — **blocks** *and* returns `Future<RecordMetadata>` | `ValueTask<AsyncKafkaFuture<RecordMetadata>>` on `IAsyncProducer`; the outer stage is the block (it completes at the core's handover `cb`; no thread parked), the inner `AsyncKafkaFuture` is the `Future` (`await future.Get()` = Java's `future.get()`); on `IProducer` it is `KafkaFuture<RecordMetadata>` — `Send` is the block (the blocking `send_with_callback`, ≤ `max.block.ms`), `future.Get()` is the `Future` (M11/P4.2) | M11/P3.5, M11/P3.6, M11/P4.2, ffi §A1 |
| **blocks** in Java, **or** returns `Future<T>`, **or** takes a completion callback — any one is enough (producer `send`/`flush`/`close`/`partitionsFor`; consumer `poll`/`commitSync`/`position`/`subscribe`/`assign`/`pause`/`resume`/`unsubscribe`) | `Task`/`Task<T>` on the **async** interface (`IAsyncProducer`/`IAsyncConsumer`) + `CancellationToken`; method name **mirrors Java** (no `Async` suffix) | the three async triggers — §4 **Sync vs async**; best-effort cancel ffi §A7/§B7. `seek` and `currentLag` block in Java too: a `Task` on `IAsyncConsumer` over `seek_*_cb` / `current_lag_cb`, a blocking member on `IConsumer` (decision 22, ledger 103) |
| `close()` / `AutoCloseable` | `IAsyncDisposable.DisposeAsync()` (+ `IDisposable`) | graceful close, then join the client's drain thread, wait for the in-flight uses, and destroy on the closing thread — §4 **Close/Dispose**; ffi §A7, §B2 |
| `KafkaException` hierarchy | Every core error is the class of its id: one generated class per Java exception class, with Java's parent (§2), `KafkaException` the root of the Kafka ones. There is no `IsRetriable` and no `IsFatal`: the class is the category (`catch (RetriableException)`), as in Java and Python. `Code` is internal, the class's C id (§7.6). The Java built-ins map to Java-named classes in the root `Confluent.Kafka` namespace (§2), each derived from the .NET built-in that stands in for Java's chain: `IllegalStateException`, `ConcurrentModificationException`, `NoSuchElementException` : `InvalidOperationException`; `IllegalArgumentException` : `ArgumentException`; `UnsupportedOperationException` : `NotSupportedException`; `TimeoutException` : `System.TimeoutException`; `ExecutionException` : `Exception`; `IndexOutOfBoundsException` : `ArgumentOutOfRangeException`. Java's `NullPointerException` has no class, as in Python (its `TypeError`): the core's -32 (`LocalNullPointerError`, which it returns for a `NULL` mandatory pointer) is an `ArgumentNullException`, with the core's message and no `ParamName`. `CorrelationIdMismatchException` extends `IllegalStateException`, as Java's does. A managed exception that went through the core as a `local_callback` error comes back as the same instance. | ffi §A5 |
| `IllegalArgumentException` / `IllegalStateException` | The Java-named classes, with Java's message, for the binding's own checks too, so a check and the core's error for one condition have one class. A closed client throws `IllegalStateException` with its Java message: "Cannot perform operation after producer has been closed", "This consumer has already been closed.", "Cannot accept new calls when AdminClient is closing." The admin client throws it at the call *(deviation, as Python's: Java's `KafkaAdminClient` returns the Result and fails its futures with it; the native handle is gone after `Close`, so the call has no Result to return; ffi §C1)*. A .NET-only precondition (Java throws `NullPointerException` or nothing) keeps `ArgumentNullException` / `ArgumentOutOfRangeException`, except a negative timeout on a consumer lookup Java does not check (`Committed`, `PartitionsFor`, `ListTopics`, `OffsetsForTimes`, `BeginningOffsets`, `EndOffsets`): it throws `IllegalArgumentException` with the core's "Timeout must not be negative", the error the core's `_with_timeout` forms return (ffi §B5). | validate **before** the FFI call — ffi §A5 |
| `wakeup()` (interrupt a blocked `poll`/`commit`) | sync `Wakeup()`; the in-flight `Poll`/`Commit` throws `WakeupException` (**one-shot**), as Java's | ffi §B5 |
| `ConcurrentModificationException` (consumer is one-op-in-flight) | `ConcurrentModificationException`, sync and async, with Java's `acquire()` message, from the binding's owner check and the core's -2 alike (decision 17). | ffi §B5 |
| `ConsumerRebalanceListener` | `IConsumerRebalanceListener` — **sync `void`** methods, on both consumers; on `IAsyncConsumer` also `IAsyncConsumerRebalanceListener` — `Task` methods (M19/P1). Java's `onPartitionsLost` default is an extension method in `ConsumerRebalanceListenerExtensions` / `AsyncConsumerRebalanceListenerExtensions`; a listener replaces it by implementing `I…WithPartitionsLost` (rule 10), and `Subscribe` refuses a public `OnPartitionsLost` without it. Registered by the `Subscribe(topics, callback)` and `Subscribe(pattern, callback)` overloads | Each method reports through `__set_callback_result`; the rebalance waits for the report. See the §4 **rebalance-listener divergence**; ffi §B6, consumer-threading §31 |
| `OffsetCommitCallback` | `IOffsetCommitCallback` — **sync `void`** `OnComplete(offsets, exception)` (`exception` is `Exception?`, the class of the error's id); passed to the `CommitAsync(callback)` / `CommitAsync(offsets, callback)` overloads (M9/P7 — **shipped**); on `IAsyncConsumer` also `IAsyncOffsetCommitCallback` — `Task OnComplete(offsets, exception)`, passed to two more `CommitAsync` overloads (M19/P1) | On `IConsumer` it runs inline on the caller's thread, inside the blocking call that delivers it (`Poll`, `Commit`, `Close`, …); on `IAsyncConsumer`, on the consumer's drain thread (`confluent-kafka-consumer-pump`) (decision 27). `offsets` is `null` on a failed commit (decision 22). An exception it throws, or the async form's faulted or cancelled `Task`, propagates out of the consumer call that delivered it (decision 12, ledger 47). See the §4 **commit-callback divergence**; ffi §B6, consumer-threading §31 |
| `Callback` (producer, `send(record, Callback)`) | `ICallback` — **sync `void`** `OnCompletion(metadata, exception)`; passed to the second `Send(record, callback)` overload on **both** producer interfaces, which still returns the `KafkaFuture<RecordMetadata>` / `ValueTask<AsyncKafkaFuture<RecordMetadata>>` (M14/P1 — **shipped**); on `IAsyncProducer` also `IAsyncCallback` — `Task OnCompletion(metadata, exception)`, passed to a third `Send(record, callback)` overload (M19/P1) | ⚠ **not the caller's task** — one ABI `Callback_t` per record (ffi §A6, decision 10). It fires on the producer's completion thread, on both surfaces, **before** the record's future completes (decision 36), with **non-null** `-1` placeholder metadata on failure; the one exception: for a serializer's `ApiException`, `KafkaProducer` / `AsyncKafkaProducer` run it once inside `Send`, on the caller's thread (behind an awaited serializer, on the thread that ended the serialization), with the placeholder, before the failed future is returned, and nothing crosses the ABI (§3); `exception` is `Exception?` (ledger 33). See the §4 **delivery-callback divergence**; ffi §A6/§A7 |
| **non-blocking** in Java — a pure local read, or an action with no completion signal (`assignment()`, `subscription()`, `paused()`, `groupMetadata()`, `wakeup()`, mock helpers) | **stays sync** — a plain **method**, a getter included, with Java's name. Except `beginTransaction()`: the core drains the queued sends first, so it waits, and `IAsyncProducer` makes it a `Task`, as Python's async classes make it `async def` | only 8 consumer members qualify — §4 **Sync vs async**, `consumer-threading.md §1` |
| method `send`, `flush`, `poll` | PascalCase, **mirror Java** — no `Async` suffix (`Send`, `Poll`); the async distinction is carried by the interface (`IAsyncProducer`/`IAsyncConsumer` async; `IProducer`/`IConsumer` the deferred sync mirror), matching `dotnet/.claude/rules/bindings.md §2.2` + the Python sibling | §4 |
| a `public static final` field or an enum constant (`UNKNOWN_PARTITION`, `ResourceType.ANY`) | Java's own name and spelling, as a C# field: a `const` for a primitive or a string that Java holds as a compile-time constant (`RecordMetadata.UNKNOWN_PARTITION`), a `static readonly` field otherwise (`Uuid.ZERO_UUID`, `Uuid.RESERVED`, `KafkaPrincipal.ANONYMOUS`, the filters' `ANY`, the mock admin clients' `DEFAULT_LOG_DIRS`, the config classes' computed defaults and collections, ledger 386), never a property; an enum member keeps the constant's name (`ResourceType.ANY`); numeric values unchanged. A .NET-only type with no Java constant behind it keeps .NET casing (`ClientQuotaMatchType`). A C# enum's `ToString()` prints the Java constant; where Java's enum overrides `toString()` (`GroupState`, `ClassicGroupState`, `GroupType`, `TransactionState`, `TimestampType`, `IsolationLevel`, `SslClientAuth`) the enum's `ToString()` prints the constant, and Java's text is the static `<Enum>.ToString(value)` of its `<Enum>Methods` class, which the binding also prints and sends. The eight config classes (`ProducerConfig`, `ConsumerConfig`, `AdminClientConfig`, `TopicConfig`, `SaslConfigs`, `SslConfigs`, `SecurityConfig`, `LogLevelConfig`) carry only Java's `public static final` fields, generated from `kafka/` (`*.g.cs`, `cargo xtask generate-error-codes`), each with Java's declared type: a Java compile-time constant is a `const`, any other field a `static readonly` field (ledger 386), a `List` an `IReadOnlyList`, a `Set` an `IReadOnlyCollection`. Their Java methods and the three client classes' constructors are not translated (M22/P2) | ledger 285; M22/P2 |
| a Java method, getters included (`topic()`, `isDone()`, `getName()`, `hasOffset()`) | a C# **method** with the PascalCase of Java's exact name, `get`, `is`, `has` and `should` kept (`Topic()`, `IsDone()`, `GetName()`, `RecordMetadata.HasOffset()`, `Uuid.GetMostSignificantBits()`), never a property; a member whose .NET name drifted from Java takes Java's (`TopicPartitionInfo.Isr()`, `IMetric.MetricName()` / `MetricValue()`, `ClientQuotaFilterComponent.Match()`). A Java static method is a C# static method: `Serdes.String()`, `ByteArray()`, `Integer()`, `Long()`, `Double()`, `UUID()`, `Void()`, each returning one shared stateless instance. Where a method is named like a type (`UpgradeType UpgradeType()`), an expression inside the class that reaches the type's members qualifies the type (`Admin.UpgradeType.UPGRADE` in `FeatureUpdate`, `Resource.ResourceType.ANY` in `ResourcePattern` and `ResourcePatternFilter`), since C# binds the simple name to the method group there; a type position needs no qualification (`TopicPartition TopicPartition()`) | ledger 365 |
| a getter and a setter of one name (`timeoutMs()`, `timeoutMs(Integer)`) | two overloads: `TimeoutMs()` reads, `TimeoutMs(int? timeoutMs)` sets and returns what Java's setter returns (the class itself for Java's `this` and for `AbstractOptions`' `T`, since .NET has no `AbstractOptions`; `void` for `RemoveMembersFromConsumerGroupOptions.Reason(string)` and `KafkaPrincipal.TokenAuthenticated(bool)`). An Options class is built by Java's chain, `new CreateTopicsOptions().TimeoutMs(5000).ValidateOnly(true)`; there is no object initializer and no keyword constructor | ledger 366; ffi §C1 (Options) |
| a setter Java names apart from its getter (`ListGroupsOptions.inGroupStates`, `ListTransactionsOptions.filterStates`) | Java's setter name (`InGroupStates(..)`, `WithProtocolTypes(..)`, `WithTypes(..)`, `FilterStates(..)`, `FilterProducerIds(..)`, `FilterOnDuration(..)`, `FilterOnTransactionalIdPattern(..)`) beside Java's getter (`GroupStates()`, `FilteredStates()`); no setter where Java has none (`ListOffsetsOptions` takes its `IsolationLevel` through Java's constructor) | ledger 367 |
| a member .NET forces to be a property | none: a property a .NET interface requires is implemented explicitly beside Java's method (`ConsumerRecords.Count()`, Java's `count()`, and an explicit `IReadOnlyCollection<T>.Count`); the inherited `Exception` ones stay; `PublicJavaMemberShapeTests` and `GeneratedErrorClassesTests` fail on any public property. A name C# forces apart is moved, not renamed: `FeatureUpdate.UpgradeType` (Java's nested enum) sits beside the class as `Confluent.Kafka.Admin.UpgradeType` (CS0102 with Java's `upgradeType()`), as `GroupMembershipOperation` does (ledger 109) | ledger 368 |
| a .NET-only getter or property | none, except where Java's type has no C# form: `ClientQuotaFilterComponent.MatchType()` tells Java's three `match()` states (`ofEntity`, `ofDefaultEntity`, `ofEntityType`) apart, since C# has no `Optional` that can itself be `null` *(deviation)* | ledger 369 |
| `byte[]` key/value | `ReadOnlyMemory<byte>` | send: pinned zero-copy — ffi §A4; receive: copy-out (default), keep-alive for a memory-form deserializer — ffi §B4 / §6.4 |
| `Headers` / `Header` and `RecordHeaders` / `RecordHeader` (record headers) | Java's interfaces `IHeaders : IEnumerable<IHeader>` (`Add` / `Remove` / `LastHeader` / `Headers(key)` / `ToArray`) and `IHeader` (`Key()` / `Value()`) in `Confluent.Kafka.Common.Header`, in every public signature; a user may implement them. Java's classes `RecordHeaders` and `RecordHeader` are `internal` and sealed, in `Confluent.Kafka.Common.Header.Internals` (§3 Java names): a user adds a header with the record's `Headers().Add(key, value)` or passes their own `IHeader`, and never names the classes. They keep Java's members: `RecordHeaders`' three constructors and `SetReadOnly()` / `IsReadOnly()`; `RecordHeader(key, value)` and, for Java's `ByteBuffer` form, `RecordHeader(ReadOnlyMemory<byte>, ReadOnlyMemory<byte>?)`, decoded on first read. A record's headers are read-only once a `KafkaProducer` sends it (`IllegalStateException("RecordHeaders has been closed.")`, Java's class), never on the mocks; a fetched record's are its own and writable. The serializers run and the headers turn read-only before the core's metadata wait, so a send that then fails on that wait has run its serializers and leaves the headers read-only (a retry of the same record through a serializer that adds a header throws that `IllegalStateException`), and a serializer's error comes from `Send` in place of the metadata timeout *(recorded deviation, as Python's: Java waits for the metadata first, so a send that times out on it calls no serializer and leaves the headers writable. Why: the core waits for metadata only after it receives the serialized record. Goes when: the core can wait for a topic's metadata before the record is serialized)* *(Python keeps `Header` / `Headers`)* | ledger 596, 599–601, 606, 608; send: the header values are copied by the ABI, which has no borrowed form, a recorded deviation from `rust/CLAUDE.md` §14 (ledger 301) — ffi §A4 |
| opaque handle | `SafeHandle` (owned) / `IntPtr` (transient) | ffi §A2/§B2 |
| `String` topic / config | UTF-8, hand-marshalled | ffi §A3/§B3 |
| `Map<String, Object>` / `Properties` (a client's configuration) | one `IReadOnlyDictionary<string, object?> configs` per `Kafka*` `Create`; a value of the C# type Java's `parseType` accepts for the key, or Java's text; a `null` meets the key's validator or is not set | §4 **Config**; ffi §0.1, §A5 |
| `Duration` (timeouts: `poll`/`close`/`committed`) | `TimeSpan` | ABI takes `int64_t` ms |
| `Map` / `Set` / `List` (returns) | `IReadOnlyDictionary` / `IReadOnlyCollection` / `IReadOnlyList` | `IReadOnlySet` post-dates netstandard2.0 → `IReadOnlyCollection` |
| a Java array `T[]` (`PartitionInfo.replicas()`, `Headers.toArray()`) | a C# array of the mapped element type (`Node[]`, `IHeader[]`), as Java's | ledger 370 (proposed) |
| a Java primitive parameter (`DescribeFeaturesOptions.nodeId(int)`) | the C# primitive (`int`), never `int?`; an `OptionalInt` getter is `int?` | ledger 181 (amended) |
| a boxed `Long` / `Integer` / `Short` / `Double` / `Float` / `Boolean` / `UUID` as a serde's type | `long?` / `int?` / `short?` / `double?` / `float?` / `bool?` / `Guid?` | null in, null out, as Java's "nullable" serdes (§3 Serdes) |
| a Java getter that maps an unset field to a sentinel (`NewTopic.numPartitions()`, `orElse(-1)`) | the same sentinel (`-1`); only `Equals` and `ToString` tell unset from the sentinel, as Java's | ledger 371 (proposed) |
| `Producer<K,V>` / `Consumer<K,V>` (generic) | **both shipped generic-only** — `Consumer<K,V>` (M6/P1b) and now `Producer<K,V>` (M11/P5): the producer trios + `ProducerRecord` are `<TKey,TValue>`, the non-generic ones removed (bytes = `<byte[],byte[]>` + `Serdes.ByteArray()`); `RecordMetadata` stays non-generic. Serialize above the bytes core, invoke-on-null, synchronous `SerializationException` wrap (§4) | §4 |

**Call-site checks that differ from Java (recorded).** Where the binding checks an argument or
a state itself, it throws Java's class, at Java's point, with Java's message. These do not, and
each goes when the reason it gives goes:

- **Strings.** An unpaired surrogate is encoded as `?` (`0x3F`), as Java's `String.getBytes(UTF_8)`
  does, by `StringSerde` and by every string the binding marshals to the C ABI (topics, header keys,
  group ids, admin strings); a result whose key the core names shows that `?`. A NUL character in a
  string argument throws `ArgumentException` at the call, because a C string cannot carry it. Java
  sends it: the broker rejects it in a topic name, but keeps it elsewhere, in offset metadata or a
  header key for example, so there the binding refuses a string Java commits or sends. A NUL in a
  `SubscriptionPattern` throws too, on the
  mocks as well, since they pass the pattern to the C ABI like the real consumers; Java sends it,
  and the broker evaluates it as a regular expression that no topic name can match. On the four
  consumers, and in the four producers' `SendOffsetsToTransaction`, a NUL in a topic or in the
  metadata of an offset to commit is refused where a null element or key of the same argument is, so the checks
  Java makes first (closed, a null element, `group.id`, a negative target time) still come first,
  and so does, in the real consumers' `Subscribe` and `Assign`, a blank topic (Java's `isBlank`: no
  character above U+0020, so a NUL counts), which the core checks only in the call the NUL stops;
  the mocks refuse it too, as their native mock could match the cut name to another topic's state.
  The core's next check is not made either: a `Subscribe` or `Assign` with a NUL topic on a consumer
  already assigned, or subscribed the other way, gets the NUL error where Java throws
  `IllegalStateException` "Subscription to topics, partitions and pattern are mutually exclusive",
  since the C ABI does not tell the binding how the consumer subscribed.
  A topic holding a NUL is never assigned, so where Java looks a partition up in the assignment
  (`Seek`, `Position`, `Pause`, `Resume`, `SeekToBeginning`, `SeekToEnd`, `CurrentLag`, the mocks'
  `AddRecord`) it gets Java's answer for a partition that is not assigned, as a null partition does
  where the call takes one (the mocks' `CurrentLag` answers 0, as for a partition with no end
  offset). The mocks' `AddRecord` and `UpdatePartitions` check the closed state first, as Java's
  `MockConsumer` does. Like a null, a NUL topic is answered before Java would pause, resume or reset
  the partitions ahead of it (A refused call does nothing, below).
  The mock consumers' `OffsetsForTimes` answers a NUL topic as Java's `MockConsumer` answers every
  map, with `UnsupportedOperationException`, and the mock consumers' constructors answer a NUL
  strategy as Java's `AutoOffsetResetStrategy.fromString` does, a `by_duration` one with the
  duration's parse failure as its cause. Not refused, as nothing acts on the
  cut string: `Seek`'s metadata, which neither Java nor the core reads; `EnforceRebalance`'s reason,
  which Java's KIP-848 consumer only logs; and the user of a `UserScramCredentialUpsertion`
  constructor, which only makes the random salt there (`AlterUserScramCredentials` refuses it). The mock
  producers' `PartitionsFor` takes a NUL topic and answers as Java's `MockProducer`: an empty list,
  or the injected exception, since no mock constructor takes a cluster and the topic cut at the NUL
  finds no partitions. Goes when the C ABI takes length-delimited strings.
- **A null header key.** A user `IHeader` whose `Key()` returns `null` makes `Send` throw Java's
  `IllegalArgumentException` "Invalid null header key found in headers" on all four producers, at
  every read of the key, so a key that turns `null` at a later read throws too (ledger 603). On an
  asynchronous producer that awaits a serializer it ends `Send`'s first stage instead, as every
  exception after that await does (`IAsyncProducer`). Java's `MockProducer` accepts it; the mocks build the record through the C ABI, which cannot carry it, as
  for a NUL in a key. The first read is checked after the serializers and before the pin (§1), the
  later ones in the record build, so all before the core's metadata wait, where Java's `doSend`
  waits for metadata first: with metadata missing, Java
  fails the future and the callback with a `TimeoutException` before it reaches the check (ledger
  607, proposed). Goes when the C ABI carries a null key and the core checks it after its metadata
  wait.
- **`NewTopic`** with a partition count or a replication factor below -1 throws
  `ArgumentOutOfRangeException` at construction; Java's future fails with
  `InvalidPartitionsException` / `InvalidReplicationFactorException`. The C ABI reads any negative
  as unset, so passing the value on would create the topic with the broker's defaults. Goes when
  the C ABI carries the value.
- **Admin null names.** An admin RPC with a null topic name, group id, partition or topic id inside an
  argument throws at the call, on all four clients, as Python's does. Where Java does not throw at the
  call too, it fails that key's future with `InvalidTopicException` / `InvalidGroupIdException` (a null
  id in `DescribeTopics`: `InvalidTopicException` "The given topic id 'null' cannot be represented in a
  request."; on Java's mock, `UnknownTopicOrPartitionException` / `UnknownTopicIdException`), or, for a
  null partition, fails a group's future when it builds the request (`AlterConsumerGroupOffsets`,
  `DeleteConsumerGroupOffsets`, `ListConsumerGroupOffsets`) or stops its admin thread (`ElectLeaders`).
  The C ABI cannot carry the null. On a closed client the closed check comes first, as in Python. Java's
  real client makes no closed check at the call and reads the argument first: an NPE at the call, or
  that key's failed future. Java's mock has no closed state. Two lookups on a Result answer
  as Java: `AlterConsumerGroupOffsetsResult.PartitionResult` of a null partition or a null-topic
  partition returns a future already failed with Java's `IllegalArgumentException` *(deviation: Java
  fails it only after the call, and with the call's error if the call failed; the Result cannot see
  that)*, and `DeleteConsumerGroupOffsetsResult.PartitionResult` throws it at the call, as Java's.
  `ListOffsetsResult.PartitionResult` of a null partition throws Java's `IllegalArgumentException` too,
  as Java's Result over a `HashMap` (a user's, or its mock's) does. Java's client-built Result throws
  `NullPointerException` first, from its immutable map. `DescribeProducersResult.PartitionResult` of a
  null partition throws `IllegalArgumentException` with Java's text, as Python's does. Every Java
  `DescribeProducersResult` throws `NullPointerException`: only Java's real client builds one, over an
  immutable map. Both stay: the binding's Results are not Java's immutable maps.
- **A null `TopicPartition` or `Uuid`.** Both are classes, as Java's (sealed, where Java's `Uuid` is
  not final), so a `null` can come in, alone, as an element or as a map key. Each method answers it
  before the argument reaches the C ABI, after the checks Java makes first (closed, owner, group, …),
  by the first case that fits:
  1. Java checks for null: the same class and message (`Assign` on the real consumers:
     `IllegalArgumentException` "Topic partitions to assign to cannot have null or empty topic").
  2. Java looks the null up and finds nothing: Java's answer, `null` printed as Java prints it (`Pause`:
     `IllegalStateException` "No current assignment for partition null";
     `ConsumerRecords.Records(null)`: an empty list).
  3. Java dereferences it, at the call or later in a future or on its own thread:
     `ArgumentNullException` at the call, as Python's `TypeError` ("partitions must not contain null";
     "reassignments must not contain a null key" where the map's values may be null).
  4. Java accepts it, but the C ABI or a .NET `Dictionary` cannot hold it: the same
     `ArgumentNullException` (the next bullet).
  5. Java accepts it and .NET can hold it: it is kept, and `Equals`, `GetHashCode` and `ToString` treat
     it as Java's do.

  A `null` never reaches `Topic()` or a BCL dictionary key. On an asynchronous client the binding's
  answer is thrown at the call where its answer for a null topic is, and otherwise comes as its answer
  for any other partition does: the asynchronous mocks fault the `Task` for `OffsetsForTimes`,
  `BeginningOffsets`, `EndOffsets` and `LosePartitions`. A Java check that comes before an answer thrown
  at the call is thrown at the call too: on `AsyncKafkaConsumer`, with a null key, the group error of a
  `Commit` and the negative-target error of an `OffsetsForTimes`, which fault the `Task` for any other
  key. The asynchronous producers fault the `Task` of `SendOffsetsToTransaction` with the
  `ArgumentNullException`, after the core's checks. A `TopicPartition` or `Uuid` parameter or return is
  annotated nullable where Python's stub says `| None` (`TopicMetadataAndConfig`'s topic id is `Uuid`,
  as the stub types it). `Equals` and `CompareTo` take a nullable argument because `IEquatable<T>` and
  `IComparable<T>` require it (CS8767); `CompareTo(null)` throws `ArgumentNullException`, as Java's
  throws.
- **A null partition Java keeps.** These throw case 4's `ArgumentNullException` where Java stores or
  skips the null. The consumer mocks throw it for `Commit` and `CommitAsync` with a null key and for
  `UpdateBeginningOffsets`, `UpdateEndOffsets` and `UpdateDurationOffsets` (Java's mock stores it with
  `putAll`). The producer mocks throw it for
  `SendOffsetsToTransaction`, after the checks Java's mock makes first. The admin mocks throw it for
  `ListPartitionReassignments` (Java's mock looks the null up and skips it), `ListConsumerGroupOffsets`
  with one group spec (Java's mock never matches it), and `UpdateBeginningOffsets`, `UpdateEndOffsets`
  and `UpdateConsumerGroupOffsets` (Java's `putAll` stores it; .NET seeds nothing, the map's other keys
  included). A null topic id is **Admin null names**. Goes when the C ABI carries a null partition.
  These stay, as a .NET `Dictionary` cannot hold a null key: the `ConsumerRecords`,
  `DeleteRecordsResult` and `ListOffsetsResult` constructors and their asynchronous twins, which Java
  stores as given; and a real `OffsetsForTimes` with a zero timeout, given or from
  `default.api.timeout.ms`, whose Java answer is a map with the null key.
- **A refused call does nothing.** Java works through the argument in order and throws when it reaches
  the null, or a topic holding a NUL; the binding answers it first, so the work Java does before it is
  not done. `Pause`, `Resume`, `SeekToBeginning` and `SeekToEnd` pause, resume or reset none of the
  partitions before it (on the mocks, a `Pause` with a partition that is not assigned, not null, and
  whose topic is neither null nor holds a NUL still pauses the ones before it, as Java's does). The
  consumer mocks' `Assign` keeps the mock's committed offsets and its subscription type, so a later
  `Subscribe` succeeds. Java's mock clears the offsets and switches to
  manual assignment first, so its next `subscribe` throws `IllegalStateException` "Subscription to
  topics, partitions and pattern are mutually exclusive". The consumer mocks' `Rebalance` clears no
  records, calls no `OnPartitionsRevoked` and keeps the assignment. Java's mock clears the records,
  calls `onPartitionsRevoked` for the removed partitions and is left with no assignment. On a real
  consumer a `Commit` or `CommitAsync` with a null key runs none of the
  callbacks earlier `CommitAsync` calls left queued, which Java's `commit()` runs first; the next call
  that delivers callbacks runs them. The admin mocks' `AlterPartitionReassignments` stores or cancels
  none of the entries before the null key. `DeleteTopics` and `DescribeTopics` with a null id send
  nothing: Java's mock deletes or describes the other ids and takes a pending `TimeoutNextRequest`,
  which on .NET is left for the next call, and Java's real `DescribeTopics` sends the request for the
  other ids. Goes when the C ABI carries a null partition and a null id, and, for a topic holding a
  NUL, when it takes length-delimited strings.
- **A null partition's error comes first.** The binding checks the null before the call, so where Java
  meets another error first, .NET reports the null. A subscribed `MockConsumer`'s `Assign` throws the
  `ArgumentNullException` where Java's mock throws `IllegalStateException` "Subscription to topics,
  partitions and pattern are mutually exclusive"; a manually assigned mock's `Rebalance` throws it where
  Java's mock throws `IllegalArgumentException` "Attempt to dynamically assign partitions while manual
  assignment in use" (the core mock's check). The consumer mocks' `BeginningOffsets` and `EndOffsets`
  answer the null before the mock's pending offsets exception and before an earlier partition's missing
  offset. A real `ListPartitionReassignments` checks every element before it sends, so a null after an
  empty-topic or negative-partition element is an `ArgumentNullException`, where Java fails the Result
  with `InvalidTopicException` at the first bad element, as a null topic already does. The admin mocks
  refuse the null where Java's mock throws `UnsupportedOperationException` "Not implemented yet" for the
  call: `DeleteRecords` with a non-empty map, `ElectLeaders`, `AlterConsumerGroupOffsets`,
  `DeleteConsumerGroupOffsets`, `DescribeProducers`, `AbortTransaction`, `ListConsumerGroupOffsets` with
  more than one group spec, and `ListOffsets` when an entry with a timestamp spec comes before the null
  key (Java's text is "Not implement yet" for `AlterConsumerGroupOffsets` and `ListOffsets`). Goes when
  the C ABI carries a null partition. Two orders are .NET's own and stay. With a null options and a null
  element or key, `ElectLeaders`, `AlterConsumerGroupOffsets`, `DeleteConsumerGroupOffsets` and
  `ListConsumerGroupOffsets` report the element, as for any other null argument, where Java's
  `options.timeoutMs()` throws first. `AsyncKafkaConsumer.CommitAsync(offsets, callback)` with an
  `IAsyncOffsetCommitCallback` reports a null callback before a null key, which comes after its group
  check, while `AsyncMockConsumer` reports the null key first, as Java's `MockConsumer#commitAsync`
  reads the map before the callback (Java has no asynchronous callback).
- **A zero timeout.** A real `BeginningOffsets` or `EndOffsets` with a null element throws
  `ArgumentNullException` "partitions must not contain null" whatever the timeout, as Python's binding
  fails for a `None` element; the binding does not read `default.api.timeout.ms` (ledger 639). Java
  returns an empty map there when the timeout, or without one `default.api.timeout.ms`, is zero. Goes
  when the C ABI carries a null partition. A timeout under 1 ms counts as zero, for any partition, where
  Java's `beginningOffsets` tests `Duration.isZero()`. Goes when the C ABI takes a timeout finer than a
  millisecond.
- **Sorting a null `Uuid`.** `CompareTo(null)` throws, so `List.Sort()`, `Array.Sort` and
  `BinarySearch`, with or without `Comparer<Uuid>.Default`, throw `InvalidOperationException` around its
  `ArgumentNullException`, as Java's sort throws. `OrderBy`, `SortedSet<Uuid>` and a comparer that calls
  `Comparer<Uuid>.Default.Compare` put the null first, and `List.Sort()` accepts a list in which it
  never compares the null (`[null, x]`, only nulls), where Java's sort throws. It stays: .NET's default
  comparer orders null first without calling `CompareTo`.
- **Undefined enum values.** A number cast to an enum that names no member (`(ResourceType)99`), which a Java
  or Python enum cannot hold, is read as the enum's own Java lookup reads that number: `UNKNOWN` for the four
  ACL enums, `ConfigResourceType`, `ScramMechanism` and `UpgradeType` (`fromCode`, `forId`, `fromType`), and
  Java's `IllegalArgumentException` with Java's message for `IsolationLevel` (`forId`) and `ElectionType`
  (`valueOf(byte)`), the whole number in the message, never truncated into a member. Where Java has no lookup
  that answers (`OpType.forId`'s null, `TransactionState`, `GroupState`, `GroupType`,
  `GroupMembershipOperation`), the call throws `ArgumentOutOfRangeException`. An instance member reads the
  value as it is and never throws (`((AclOperation)99).Code()` is `99`). It stays: a C# cast can always make
  such a value.
- **After close.** The producer's `Flush`, `PartitionsFor` and `Metrics`, the consumer's
  `Metrics`, and `MockProducer`'s and `AsyncMockProducer`'s `PartitionsFor`, `Metrics`,
  `CompleteNext`, `ErrorNext`, `Clear`, `HistoryCount`, `SendException`, `FlushException`,
  `PartitionsForException`, the five `*TransactionException` setters
  and the transaction state readers (`TransactionInitialized` to `UncommittedOffsets`), and
  `MockConsumer`'s and `AsyncMockConsumer`'s `Rebalance`, `LosePartitions`, `SetMaxPollRecords`,
  `SetPollException`, `SetOffsetsException`, `UpdateBeginningOffsets`, `UpdateEndOffsets`,
  `UpdateDurationOffsets`, `ScheduleNopPollTask` and `LastPollTimeout` throw the closed client's
  `IllegalStateException`, because the native handle is gone; Java answers (Java's producer mock
  checks for close only in `send`, `flush`, `fenceProducer` and the transaction methods, and of its
  consumer mock's own methods only `addRecord` and `updatePartitions` check, which throw here too).
  Goes when the native object outlives `Close`.
- **The core admin mock.** `MockAdminClient.Builder` checks that live only in the core mock
  (`controller(int)` out of range, `numBrokers` below the log-dir count, `Build()` with no
  brokers, `AddTopic` with a leader without log dirs) and `SetFetchesRemainingUntilVisible` on an
  unknown topic throw the core's `IllegalArgumentException`; Java's throw `IndexOutOfBoundsException`
  and `RuntimeException`. Goes when the core mock throws Java's. `CreateDelegationToken` with no
  renewer throws Java's `IndexOutOfBoundsException` "Index: 0, Size: 0" at the call, as Java's mock
  reads `renewers().get(0)`.
- **Consumer deserializers.** The config takes no classes. On `KafkaConsumer` and `AsyncKafkaConsumer` a
  deserializer is an argument of `Create` or, for an argument that is null, a function under `key.deserializer` /
  `value.deserializer` (§4 **Serializers**); a null argument whose key is missing or null throws Java's
  `ConfigException` "Invalid value null for configuration key.deserializer: must be non-null." (the value
  likewise). The mock consumers take no deserializers, as Java's: `AddRecord` takes a typed `ConsumerRecord`,
  whose key and value `Poll` hands back. They cross the C mock as ids in the record's `void *` slots, resolved
  through a table in the mock; a polled record is a new instance copied out of the native batch *(deviation:
  Java returns the instance added)*. The binding's decode tests run the real consumers over the C mock.
- **Negative partitions.** The consumer leaves a negative partition to the core, which answers as
  Java does: `seek`, `pause`, `resume` and the real consumers' `currentLag` throw
  `IllegalStateException` "No current assignment for partition t--1"; `position` throws "You can
  only check the position for partitions assigned to this consumer.", an `IllegalStateException`
  on the real consumers and an `IllegalArgumentException` on the mocks; the mocks' `currentLag`
  returns 0; on the mocks `beginningOffsets` / `endOffsets` throw `IllegalStateException` "The
  partition t--1 does not have a beginning offset." / "… an end offset." and `offsetsForTimes`
  `UnsupportedOperationException` "Not implemented yet."; `assign` and `commit` accept it. Nothing
  is recorded.
- **A null config value** follows Java per key: a key whose Java validator rejects null throws
  `ConfigException` with that validator's message (`Internal/ClientConfigs.cs`, from the generated
  `Internal/ConfigTypes.g.cs`, §4 **Config**); any other null value is not set, as in
  Python *(deviation: with several null keys .NET reports the first in the dictionary's order,
  Java the first in `ConfigDef` order)*.

**Do NOT build:** the ecosystem `confluent-kafka-dotnet` shape (`ProduceAsync`,
delivery-report handlers, `Message<K,V>`, `value.serializer` kwargs). Target the
**Java** client, per `dotnet/.claude/rules/bindings.md §2`.

⚠ **"delivery-report handlers" above is about ckd's shape, not about Java's
`Callback` (M14/P1).** The shipped `ICallback` +
`Send(record, ICallback)` is the **Java** signature
(`Producer.java:86` — the callback is an additional parameter and the overload
still returns the `Future`), so it is on the target side of this line, not the
forbidden side. What stays out is ckd's *term of art*: a `DeliveryReport<K,V>`
**result object** handed to a handler, plus the `Action<DeliveryReport<K,V>>`
`Produce(...)` fire-and-forget shape that has no `Future`/`Task` at all. Neither
is being added. If a future phase is tempted to rename toward ckd's vocabulary,
that is what this bullet forbids.

### Java names (CKRDA0013)

`analyzers/Confluent.Kafka.Analyzers/JavaNameAnalyzer.cs` checks every public type and member of
`Confluent.Kafka` against Java's, read from `analyzers/java-api.txt`, which
`cargo xtask java-api ../dotnet/analyzers/java-api.txt` writes from `kafka/` (`--check` fails when it is
out of date). The rule:

1. A type has Java's simple name. An interface adds `I`, an async peer `Async` (`IAsyncProducer`,
   `AsyncKafkaProducer`). A Java nested type C# cannot nest under its name (CS0102) sits beside its outer
   type with its bare name. Deviation (M23/P7, ledger 540): Java's `ByteBuffer` serde family is named after the
   .NET type that stands for `ByteBuffer`: `ReadOnlyMemorySerializer`, `ReadOnlyMemoryDeserializer`,
   `Serdes.ReadOnlyMemorySerde`, `Serdes.ReadOnlyMemory()`. The allowlist carries the `unmatched` / `missing` pairs.
   A type keeps its Java kind, or it is a `kind` finding. A Java interface is a C# interface named `I` and Java's
   name (`IHeader`, never `Header`), which a user can implement as a Java user does; the static class of its static
   methods (rule 10) is not checked. A Java enum is a
   C# enum, a Java abstract class an abstract class, and a Java class a class that is neither abstract nor static:
   never a struct, whose `default` and parameterless constructor Java's class does not have, and which cannot be
   `null` where Java returns `null`.
2. A method is the PascalCase of Java's exact name, `get`, `is`, `has` and `should` kept; never a property.
3. A getter and a setter of one name are overloads.
4. A Java static method keeps its name and stays a static method, a static factory (a static method that
   builds an object of its type) included: never a constructor, `Parse` or a property.
5. Fields and constants keep Java's spelling (ledger 285). A public field Java does not declare `final`, which a
   Java caller assigns (`MockProducer.sendException`), is a setter method named after the field, as Java names a
   setter after its field (`timeoutMs(Integer)`): one parameter, of the field's name
   (`SendException(Exception? sendException)`), and no `Set<Field>` method. `java-api.txt` marks each `final`
   field, so CKRDA0013 tells the two apart.
6. Parameters keep Java's names, the interface's declaration first. In an exception's constructor a
   `Throwable`, of any class (`InterruptException`'s `InterruptedException`), is `innerException`, and a
   `String` Java names `s` or `msg` is `message`. A Java `long` and the `TimeUnit` that qualifies it are one
   `TimeSpan`. A parameter of one of Java's collection interfaces takes its read-only counterpart, so a caller
   passes what a Java caller passes (a LINQ query is collected with `ToList()`, as a `Stream` with `collect`), and
   a collection the binding hands to user code, a listener's partitions for one, has the same type:

   | Java | .NET |
   |---|---|
   | `Iterable<T>` | `IEnumerable<T>` |
   | `Collection<T>`, `Set<T>` | `IReadOnlyCollection<T>` (netstandard2.0 and .NET Framework have no `IReadOnlySet<T>`) |
   | `List<T>` | `IReadOnlyList<T>` |
   | `Map<K, V>` | `IReadOnlyDictionary<TKey, TValue>` |

   CKRDA0013 checks each parameter it pairs with Java's. A method keeps the copy it makes of a collection it
   stores: the type says what it reads, not that the caller's collection stays unchanged.
7. .NET's own forms: `ToString`, `Equals`, `GetHashCode`; `CompareTo`;
   `GetEnumerator` for `Iterable`; `Dispose` / `DisposeAsync` for `Closeable`; `Message` /
   `InnerException`; `IEquatable<T>.Equals`; a C# enum covers `name`, `ordinal`, `values` and `valueOf`.
   `Equals` and `IEquatable<T>.Equals` stand for Java's `equals`, `GetHashCode` for `hashCode`: a type overrides
   them exactly where its Java type, or a Java supertype, overrides those (CKRDA0013), and elsewhere both compare
   references, as Java's do. No public type has an `operator ==` or `!=`, a record's included: `==` compares
   references, as Java's does, and cannot be added or removed after a release without changing what a user's `==`
   means (CKRDA0018).
   `Enum.GetValues` and `CompareTo` order by value, not by Java's declaration (`ConfigResourceType`…), and
   `Enum.Parse` accepts numbers and comma lists; the binding's own lookups never use it. Every member's number is
   written out and never changes once released, since C# compiles it into each caller: a constant Java adds sits at
   Java's place in the declaration, with Java's integer field or else the next unused number
   (`PublicJavaEnumConstantsTests` pins them; CKRDA0017 asks for the written number in `src/`, and CA1069 refuses
   two members with one number). A member that overrides
   or implements a `System` member keeps its parameter names. A method may end with an
   optional `CancellationToken cancellationToken`.
8. Java's constructor and method overloads, each in Java's parameter order; a `Properties` overload is its
   `Map` overload, and an overload taking a `java.util.regex.Pattern` is not translated. A Java abstract
   class's constructors are `protected`; a struct or sealed class has none. The constructors of the four real
   clients (`KafkaProducer`, `AsyncKafkaProducer`, `KafkaConsumer`, `AsyncKafkaConsumer`) are static `Create`
   methods with the constructor's parameters in Java's order, and the classes have no public constructor
   *(deviation, ledger 573. Why: building a client may await a serde's `Configure`, which a constructor cannot)*;
   the asynchronous ones return a `Task` and take rule 7's token. Each overload is a member of its own:
   no public or protected method or constructor, on any public type, takes an optional parameter other than a last
   `CancellationToken cancellationToken` (rule 7). A default is compiled into each caller, so a parameter added
   later breaks every caller compiled before it, where a new overload breaks none.
9. A Java enum's methods sit in a top-level static class named after the enum plus `Methods`, beside the enum
   (`ScramMechanismMethods`), as C# 14 extension members. Java's static methods go in an
   `extension(ScramMechanism)` block, so a C# 14 caller writes `ScramMechanism.FromMechanismName(…)` and an
   older one `ScramMechanismMethods.FromMechanismName(…)`. Its instance methods go in an
   `extension(ScramMechanism mechanism)` block or are `this` extension methods: `mechanism.MechanismName()` on
   every C# version. A Java static field of the enum (`SslClientAuth.VALUES`) is a `static readonly` field of the
   `<Enum>Methods` class, outside the blocks, since a block cannot hold one (CS9282). Java's `toString()` override
   is a static `ToString(<Enum>)` in the `extension(<Enum>)` block: an instance extension named `ToString` is never
   called. CKRDA0015 checks the class's `s_values` or `VALUES`, Java's `values()` or `VALUES` written out, since
   `Enum.GetValues(Type)` is not Native AOT safe: it lists every member of the enum once, as `Enum.MEMBER`, in
   declaration order. A list of anything else about the members is built from that list (`SecurityProtocol`'s
   `s_names`, `ElectionType`'s "must be one of" text, ledger 640). CKRDA0015 also checks each `switch` expression of the class that names a member of
   its enum, the lookups written out for the same reason (`FromString`, `ForId`, `MechanismName`): every member
   has an arm, in its pattern or its answer, or is the default arm's answer (`_ => UNKNOWN`), and no member has
   two arms; the arms' order is free. A lookup written another way is not checked: the `FromCode` range casts of
   `AclOperation`, `AclPermissionType`, `PatternType` and `ResourceType`, and `ScramMechanism`'s
   `FromMechanismName` (follow-up F13).
10. A Java interface's `default` method is not declared on the .NET interface, which cannot hold a body on
    netstandard2.0. It is an extension method in a top-level static class named after the interface without
    its `I` plus `Extensions`, beside it (`ConsumerRebalanceListenerExtensions`). An interface
    `I<Interface>With<Method>` (the method's name without a leading `On`) extends the interface and declares
    only that method (`IConsumerRebalanceListenerWithPartitionsLost : IConsumerRebalanceListener`). The
    extension method calls the object's own method when it implements that interface, and runs Java's default
    otherwise; a user replaces the default by implementing that interface instead of the main one. Java's
    `Admin` defaults that only convert their arguments or fill in the options (`createTopics(newTopics)` passes
    `new CreateTopicsOptions()`) stay members of `IAdmin` and `IAsyncAdmin`, one member per Java overload with no
    optional parameter, each client writing the default's body; their clients are their only implementers
    (allowlisted). A default Java adds to `Admin` later follows the rest of this rule. A Java interface's static
    method goes in an `extension(IAdmin)` block of a static class with the Java interface's name: `Admin.Create(…)`,
    and on C# 14 `IAdmin.Create(…)`. An overloaded default gets one interface per overload, named after the parameter the
    overload adds: `ISerializerWithHeaders<T>` for `serialize(String, Headers, T)`; when two overloads add a parameter
    of the same name, its type is added too. Java's `close()` is not a rule-10 default: `Closeable` is `IDisposable`
    (rule 7), which an implementer adds beside the interface, and there is no `I…WithClose`. Because the analyzer does
    not ship, each client that calls a rule-10 default checks the object it is given once: a public method of the
    default's name and parameters without the interface that replaces it, or, on the four real clients (the mocks never
    dispose a serde), a public `Close()` on a serde that is not `IDisposable`, throws `IllegalArgumentException` naming
    what to implement *(best effort: under trimming or Native
    AOT an uncalled method can be removed, and then the check passes)*.

**No public class from an `internals` package.** `RecordHeader` and `RecordHeaders` are `internal`: Java's package is
`common.header.internals` and they are not `@InterfaceAudience.Public` (`rust/CLAUDE.md` §2), and C# makes no exception
for them, so `java-api.txt` does not list them (ledger 608). A user adds headers with `IHeaders.Add` or their own
`IHeader` *(the Rust core keeps the two classes public with `public-in-rust`, and Python keeps public `Header` /
`Headers`; a .NET user who builds a `ConsumerRecord` or a `RecordDeserializationException` writes their own
`IHeaders`)*. Outside the Public list only `MockAdminClient` (Java's test jar) and the exception classes (§2
**Errors**) are public.

A difference is fixed or listed, in `analyzers/`: `java-name-allowlist.txt` (kept on purpose, each group
under a comment saying why), `java-name-pairs.txt` (a renamed type and the Java type it translates, so its
members are compared) or `java-name-baseline.txt` (gaps still to fix). The lists only shrink: a line that
matches nothing is CKRDA0014, and `cargo xtask dotnet-java-name-baseline` rewrites the baseline from a
build, refusing a finding it does not hold unless `--add` is given. The analyzer and the lists are not in the
package.

