# M27 Stage 5 — fewer allocations per record in the .NET producers

Status: agreed 2026-12-28 (production change). Actor and Critic number: N=142. Decisions (§15): D1 (a), D2 (a), D3 (a),
D4 (a), D5 (a), as recommended. A scratch prototype of the four changes (`wt/m27-p5proto`, not on this branch), quick
A/B against Stage 4, Rust sync, 2 runs each: 1 KiB 429,387 → 497,469 msg/s (+15.9%), 504 → 344 B/record, GC pause
17.4% → 12.4%; 100 B 989,792 → 1,221,513 (+23.4%), 509 → 334 B/record, GC pause 22.2% → 12.6%.

Branch `dev_prashah_m27_dotnet_perf`, on top of Stage 4 (tip `a010bd862`). Line numbers are at `a010bd862`.

Short names used below:

| Short | File |
|---|---|
| `DS` | `dotnet/src/Confluent.Kafka/Internal/DeliveryState.cs` |
| `DR` | `dotnet/src/Confluent.Kafka/Internal/DeliveryReporter.cs` |
| `RMM` | `dotnet/src/Confluent.Kafka/Internal/Interop/RecordMetadataMarshal.cs` |
| `FS` | `dotnet/src/Confluent.Kafka/Internal/FutureState.cs` |
| `PR` | `dotnet/src/Confluent.Kafka/Producer/ProducerRecord.cs` |
| `RH` | `dotnet/src/Confluent.Kafka/Common/Header/Internals/RecordHeaders.cs` |
| `SPR` | `dotnet/src/Confluent.Kafka/Internal/SerializedProducerRecord.cs` |
| `NP` | `dotnet/src/Confluent.Kafka/Internal/NativeProducer.cs` |
| `CL` / `FM` | `dotnet/CLAUDE.md` / `dotnet/.claude/rules/ffi-marshalling.md` |
| `ALLOC` | the allocation study, `/private/tmp/claude-501/-Users-pranavshah-WorkSpace-Confluent-kafka-clients/4c3c77f6-0dc1-488e-a1aa-29c72a45aef7/scratchpad/m27/alloc/ALLOCATIONS.md` (scratchpad, not in the repo) |
| `expGC` | the GC runs, `…/scratchpad/m27/results/expGC/1024/` (same scratchpad) |

## 1. In one paragraph

Each record the .NET producer sends makes 8 small objects, 520 bytes in all (ALLOC, "Result in one paragraph").
The .NET garbage collector then pauses the producer often: 17% of the time at 1 KiB. Three of those objects are not
needed, and one call per record does useless work. This stage removes them: (1) reuse the topic string the record
already has instead of decoding a new one, (2) make a small hidden object only when it is used, (3) make a record's
headers object only when someone asks for it, (4) wake waiting threads only when a thread waits. Nothing changes for
the user: same API, same errors, same results. Expected saving: 176 of 520 bytes per record (−34%).

### Words used in this plan

| Word | Meaning |
|---|---|
| GC | The .NET garbage collector. It frees objects nobody uses any more. |
| gen0, gen1, gen2 | The GC sorts objects by age. New objects are in gen0, which is collected often and cheaply. An object still alive at a GC moves to gen1, then to gen2. gen2 is collected rarely and costs the most. |
| promoted | An object that is still alive when a GC runs is copied ("promoted") to the next, older generation. Promoted bytes are the expensive ones. |
| GC pause | Time when the runtime stops .NET threads to collect. A native thread that calls into .NET during a pause waits. |
| core I/O thread | The Rust core's thread that talks to the brokers. Since Stage 3 it calls .NET once per record, for the delivery callback (FM §A6). If a GC is running, it waits, and the producer stops sending. |
| closure | A small hidden object the C# compiler makes when a lambda (`() => …`) uses a local variable or a parameter. |
| `lock` / `Monitor.Wait` / `Monitor.PulseAll` | `lock (x)` lets one thread at a time into a block. `Monitor.Wait(x)` sleeps inside it until woken. `Monitor.PulseAll(x)` wakes every thread sleeping on `x`. |
| SyncBlock | A small native record the runtime attaches to an object when it needs more than a simple lock, for example a list of sleeping threads. The GC must clean it up when the object dies. |
| CAS | `Interlocked.CompareExchange`: "set this field to B, but only if it still holds A", as one step no other thread can split. |
| P/Invoke | A call from .NET into the native (Rust) library. |

## 2. Why: what was measured

All at 1 KiB records, sync `KafkaProducer` over the Rust core, 3 local brokers, as in Stages 3–4.

| Fact | Value | Source |
|---|---|---|
| Objects per record | 8 objects, 520 B: 5 on the caller's thread (320 B), 3 on the core I/O thread (200 B) | ALLOC, "Result in one paragraph" and the ranked table |
| Bytes that survive gen0 | 374–379 B per record (74%); 297–299 B reach gen2 | ALLOC, "Promotion (measured)" |
| GCs per second | 41–43 GCs/s (from `GCStart` events), each about 4 ms (3,511 ms of pause over 836 GCs in 20.5 s) | ALLOC, "Promotion (measured)" |
| Time paused for GC | 17.1–17.7% (traces); 17.3% and 17.8% (dotnet-counters, two runs) | ALLOC; `expGC/rdef/dotnet-sync-rust/p1,p2/counters.csv` (`dotnet.gc.pause.time`) |
| GCs by generation (counters) | gen0 17.7–18.4/s, gen1 17.4–18.0/s, gen2 8.0–8.6/s. The counter files each GC once, under its highest generation, so the sum is the GC rate | same `counters.csv` files; ALLOC explains the counting |
| Server GC (fewer, bigger GCs) | .NET over Rust 438,285 → 486,889 msg/s (+11.1%); librdkafka 517,084 → 527,708 (+2.1%); the gap to librdkafka −15.2% → −7.7% | `expGC/{rdef,rsrv,ldef,lsrv}/*/p{1,2}/results.json` (mean of 2 runs each) |
| Pure Rust producer, no .NET | 576,476–596,769 msg/s (4 runs) | `…/scratchpad/m27/results/expPure/1024/pure/rust-pure/p{1..4}/results.json` |

So GC pressure costs the .NET client a lot, while librdkafka barely cares about the GC mode, although its .NET client
allocates more per record (662–694 B against 502–511 B, `expGC` counters): a GC stops its poll and sending threads, never
its network threads. The brief also reports a ~4.3 ms pause after each broker response in a packet capture (not re-read for this
plan).

## 3. The four changes at a glance

| # | Change | Where today | Saves per record | On which thread | Risk |
|---|---|---|---|---|---|
| 1 | Reuse the record's topic string | `RMM:44` | 112 B (this 43-character topic), one P/Invoke, a UTF-8 decode | core I/O | low |
| 2 | Make the closure only when it is used | `DR:111` | 32 B | core I/O | none |
| 3 | Make a record's headers object only when asked | `PR:104` | 32 B | caller | low–medium (public class) |
| 4 | Pulse only when a thread waits | `FS:120`, `FS:429` | no bytes; about 32 ns of CPU and some GC clean-up (estimate) | core I/O | low |

Bytes and sizes are ALLOC's measured object sizes ("Ranked table", rows 2, 6, 8; "Top easy wins").

## 4. Change 1 — reuse the record's topic string

### 4.1 What happens today

The core calls the delivery callback with a borrowed native `RecordMetadata`. The binding copies it into a .NET
`RecordMetadata` with six native calls, one per field (`RMM:27-50`). One of them returns the topic as a C string, which
the binding turns into a brand-new .NET string (`RMM:34`, `RMM:44` → `Utf8Marshal.PtrToString`,
`Internal/Interop/Utf8Marshal.cs:35-50`: a byte-by-byte length scan, then `Encoding.UTF8.GetString`).

But the state of the send already holds the record's own topic string: `NP:389` (sync) and `NP:359-360` (async) pass
`record.Topic` to the `DeliveryState` constructor, which keeps it in `_topic` (`DS:75`, `DS:106`).

```
Worked example. The user sends to "orders".

TODAY, on the core I/O thread, per record:
  native metadata ──6 P/Invokes──► offset, partition, topic pointer, timestamp, key size, value size
  topic pointer "orders\0" ──scan + UTF-8 decode──► NEW string "orders"        (a new object, every record)
  new RecordMetadata(NEW "orders", …)

AFTER:
  native metadata ──5 P/Invokes──► offset, partition, timestamp, key size, value size
  state._topic  (the user's own "orders", already in memory) ──► new RecordMetadata(_topic, …)
```

### 4.2 Can the core report a different topic? No.

The core's metadata topic always comes from the record's topic:

- A delivered record: the batch's `TopicPartition` is built from the record's topic (`rust/src/producer/internals/record_accumulator.rs:1400`), and the metadata reads it (`rust/src/producer/internals/future_record_metadata.rs:310-328`).
- A record refused inside `send` (a metadata timeout, a too-large record): the placeholder metadata uses the record's topic (`rust/src/producer/kafka_producer.rs:2714-2715`).
- The mock: `rust/src/producer/mock_producer.rs:1387` (success) and `:419` (failure) use the record's topic.
- The C callback always gets "the record's metadata (the placeholder Java delivers for a failed record)" (`rust/src/ffi/producer/callback.rs:25-27`).
- Java does the same: `KafkaProducer.java:1110` appends with `record.topic()`, `MockProducer.java:320` builds `new TopicPartition(record.topic(), partition)`.

**Every caller.** `RecordMetadataMarshal.CopyOut` has one caller, `DeliveryState.CopyOutcome` (`DS:497-510`), which is
called from:

| Path | Code | Covered by the change |
|---|---|---|
| Real producer, delivered or refused record (sync and async producers) | `ArriveSync` → `CopyOutcome` (`DS:457-460`) | yes |
| Mocks (`MockProducer`, `AsyncMockProducer`) | `Arrive` → `CopyOutcome` (`DS:447-451`) | yes |
| Async producer's state | `AsyncDeliveryState` derives from `DeliveryState` and passes the topic to it (`Internal/AsyncDeliveryState.cs:46-53`) | yes |
| Transactions | no `RecordMetadata` | n/a |
| Unreadable metadata (catch) | already uses `_topic` (`DS:507`) | unchanged |

### 4.3 The one case that would change: a broken character in the topic

.NET strings can hold an "unpaired surrogate", half of a two-part character, which UTF-8 cannot carry. The binding
writes it as `?` (`Utf8Marshal.cs:28-31`), so the core holds `"t?u"` for the topic `"t\uD800u"`. Today the callback
sees `"t?u"`, and a test checks exactly that (`dotnet/tests/Confluent.Kafka.UnitTests/PublicProducerSendStringTests.cs:174-191`,
the assert at `:188`). If we always reused `_topic`, it would see `"t\uD800u"`. That is Java's answer (Java's metadata
topic is the record's own `String`, above), but it is a visible change, and `CL:875` says "a result whose key the core
names shows that `?`".

So the plan (decision D1, recommendation (a)): reuse `_topic` only when it holds no surrogate character at all; then the
round trip is exact and the result is the same string. Otherwise read the core's copy, as today. Real Kafka topic names
are ASCII only, so the fallback never runs in practice.

### 4.4 Code

Before (`RMM:27-50`, trimmed):

```csharp
internal static RecordMetadata CopyOut(IntPtr metadata)
{
    IntPtr outErr = IntPtr.Zero;
    long offset = NativeMethods.RecordMetadataOffset(metadata, ref outErr);
    KafkaException.ThrowIfFfiFailed(ref outErr);
    int partition = NativeMethods.RecordMetadataPartition(metadata, ref outErr);
    KafkaException.ThrowIfFfiFailed(ref outErr);
    IntPtr topic = NativeMethods.RecordMetadataTopic(metadata, ref outErr);
    KafkaException.ThrowIfFfiFailed(ref outErr);
    // … timestamp, serializedKeySize, serializedValueSize the same way …
    return new RecordMetadata(
        Utf8Marshal.PtrToString(topic) ?? string.Empty,
        partition, offset, timestamp, serializedKeySize, serializedValueSize);
}
```

After (sketch):

```csharp
// `recordTopic`: the topic of the record this metadata describes, which the core reports unchanged. It is used as it
// is unless it holds a surrogate: an unpaired one crossed as '?', so then the core's copy is read, as before.
internal static RecordMetadata CopyOut(IntPtr metadata, string recordTopic)
{
    IntPtr outErr = IntPtr.Zero;
    long offset = NativeMethods.RecordMetadataOffset(metadata, ref outErr);
    KafkaException.ThrowIfFfiFailed(ref outErr);
    int partition = NativeMethods.RecordMetadataPartition(metadata, ref outErr);
    KafkaException.ThrowIfFfiFailed(ref outErr);
    string topic = HasSurrogate(recordTopic) ? ReadTopic(metadata) : recordTopic;
    // … timestamp, serializedKeySize, serializedValueSize as before …
    return new RecordMetadata(topic, partition, offset, timestamp, serializedKeySize, serializedValueSize);
}

private static bool HasSurrogate(string value)
{
    foreach (char c in value)
    {
        if (char.IsSurrogate(c)) { return true; }
    }
    return false;
}
```

and in `DS:502`: `_delivered = RecordMetadataMarshal.CopyOut(metadata, _topic);`.
`RecordMetadata` keeps the string it is given (`Producer/RecordMetadata.cs:74-82`), so `metadata.Topic()` becomes the
very string the user put in the record.

## 5. Change 2 — make the closure only when it is used

### 5.1 What happens today

`DR:87-113`, trimmed:

```csharp
internal bool RunNowOrHand(DeliveryState state)
{
    if (!state.HasAsyncCallback && !_asyncCallbackSent)
    {
        return true;                       // the usual case: run the callback right here
    }

    lock (_chainGate) { /* … */ }
    _completion.Post(() => RunChain(state, queued: true));   // rare: hand it to the chain
    return false;
}
```

The lambda on the last lines uses the parameter `state`. For that, the C# compiler moves `state` into a hidden closure
object. It makes that object **at the very first instruction of the method**, before the `if`. So the usual case,
which returns on line 3, still pays 32 B per record. The compiled code confirms it: `IL_0000: newobj
…'<>c__DisplayClass17_0'::.ctor()` comes before the early `ret` at `IL_002c` (`…/scratchpad/m27/alloc/ilspy/DeliveryReporter.il:225-244`).

In plain words, the compiler turns today's method into roughly:

```
RunNowOrHand(state):
    c = new Closure { self = this, state = state }   // 32 B, every call
    if (no async callback anywhere) return true      // the usual case: c was never needed
    …
    Post(new Action(c.Run))
```

### 5.2 The fix

Move the lambda into its own small method. Its closure is then made only when that method runs.

```
RunNowOrHand(state):
    if (no async callback anywhere) return true      // nothing made
    …
    HandToChain(state)

HandToChain(state):
    c = new Closure { … }                            // only on the rare path
    Post(new Action(c.Run))
```

After (sketch):

```csharp
    lock (_chainGate) { /* unchanged */ }
    HandToChain(state);
    return false;
}

// Its own method: a lambda that captures a parameter makes its closure where the method starts, so here it is made
// only for a completion handed to the chain.
private void HandToChain(DeliveryState state) => _completion.Post(() => RunChain(state, queued: true));
```

The behaviour is identical: the same lambda runs on the same thread in the same order. If the JIT inlines
`HandToChain`, the allocation stays inside the rare branch. The mocks never call `RunNowOrHand` (they use `Deliver`,
`DR:67-81`), so no allocation test sees this today (ALLOC, "Cross-check with the budget tests").

## 6. Change 3 — make a record's headers object only when asked

### 6.1 What happens today

Every `ProducerRecord` makes a `RecordHeaders` object in its constructor, also when there are no headers (`PR:104`:
`_headers = new RecordHeaders(headers)`, with `headers` null). That is 32 B per record on the caller's thread (ALLOC,
row 6). The perf harness builds `new ProducerRecord<byte[], byte[]>(topic, value: value, key: key)`
(`dotnet/tests/Performance/PerfV3/V3Backends.cs:107`, `:110`, `:142`, `:161`), so it never has headers.

`ProducerRecord.Headers()` is public API, Java's `ProducerRecord.headers()`. Its promises must stay exactly as they are.

### 6.2 The idea, with a picture

Only a record built with `headers: null` changes. A record built with any headers argument, even an empty one, makes
its object at once, as today, so the constructor's null-header check (`RH:81-86`) still runs at construction.

The field `_headers` gets one extra meaning, so the record needs no new field (a new `bool` field would grow the
record from 72 B to 80 B and eat a quarter of the saving):

```
_headers holds          means                                          made by
─────────────           ─────                                          ───────
null                    no headers object yet; still writable          the constructor (headers: null)
SentWithNone (marker)   no headers object yet; a KafkaProducer         SealHeaders(), at the send
                        already sent the record, so any object made
                        later must be read-only
a real RecordHeaders    the record's headers object                    the constructor, or Headers() on first call

Moves (each one CAS on the one field, so two threads can never both win):
  null ──Headers()──► new writable object        null ──send by KafkaProducer──► SentWithNone
  SentWithNone ──Headers()──► new read-only object
  real object ──send by KafkaProducer──► same object, made read-only (as today)
```

`SentWithNone` is one internal, already read-only `RecordHeaders`, never handed to anyone (in case it ever were, its
`Add` throws).

### 6.3 Every promise, and how it stays the same

| Promise (Java's `headers()` and today's .NET) | Today | After |
|---|---|---|
| `Headers()` is never null | set in the constructor (`PR:104`) | made on the first call |
| The same instance on every call | one field (`PR:219`) | the first CAS wins; every later call reads the winner |
| Writable until a `KafkaProducer` sends the record | sealed after the serializers (`Producer/KafkaProducer.cs:193`, `Producer/AsyncKafkaProducer.cs:261`, `:287`) | an object made after the send is born read-only (the marker says so) |
| Read-only after: `Add` / `Remove` throw `IllegalStateException("RecordHeaders has been closed.")` | `RH:273-279` | the same code, the same message |
| The mocks leave them writable | the mocks never seal | the mocks never seal, so a later `Headers()` is writable |
| A serializer that throws leaves them writable | the seal is skipped on a throw (`KafkaProducer.cs:182-193`) | the seal is still the last step, skipped on a throw |
| A serializer's headers form gets the record's own headers, writable during the call | `SPR:72`, `SPR:99` | the object is made for it, before the call |
| A header added before the send is sent | the instance is captured | the object exists, and the seal returns it to the send |
| A retry of a sent record through a header-adding serializer throws "RecordHeaders has been closed." (`CL:857`) | the sealed instance | `Headers()` makes the object read-only (marker), so `Add` throws the same |
| `Equals`, `GetHashCode`, `ToString` | over `Headers()` (`PR:231-272`) | over `Headers()`: makes the object when missing, so the values are the same: an empty list, hash 1 (`RH:229-241`), and `ToString` prints `isReadOnly = true` after a `KafkaProducer` send (`RH:244-261`) |
| The send sees "no headers" and picks the no-headers constructor (Stage 4) | an empty object: `Entries` is null (`RH:98`), `entries is null` (`Internal/Interop/ProducerSendMarshal.cs:216-226`) | no object: `record.Headers?.Entries` is null, the same branch (`ProducerSendMarshal.cs:186`, `:216`) |

Only `Equals` and `GetHashCode` allocate the object for a record without one; they are not on the send path.

### 6.4 Code

Before (`PR:43`, `PR:104`, `PR:219-221`, `PR:256`; `KafkaProducer.cs:182-195`; `SPR:72`):

```csharp
private readonly RecordHeaders _headers;
…
_headers = new RecordHeaders(headers);
…
public IHeaders Headers() => _headers;
internal RecordHeaders OwnHeaders => _headers;
…
result = unchecked((31 * result) + _headers.GetHashCode());

// KafkaProducer.SendValidated
serialized = SerializedProducerRecord.Serialize(record, …, mock: false);
…
record.OwnHeaders.SetReadOnly();
return _native.Send(serialized, callback);

// SerializedProducerRecord.Serialize
RecordHeaders headers = record.OwnHeaders;
```

After (sketch):

```csharp
// PR: null until the record needs a headers object, so a record built without headers allocates none.
private RecordHeaders? _headers;
…
_headers = headers is null ? null : new RecordHeaders(headers);
…
public IHeaders Headers() => OwnHeaders;

// The record's own headers, made on first use: read-only from birth when a KafkaProducer already sent the record.
internal RecordHeaders OwnHeaders
{
    get
    {
        while (true)
        {
            RecordHeaders? current = Volatile.Read(ref _headers);
            if (current is not null && !ReferenceEquals(current, RecordHeaders.SentWithNone))
            {
                return current;
            }

            RecordHeaders made = new RecordHeaders();
            if (current is not null)
            {
                made.SetReadOnly();
            }

            if (ReferenceEquals(Interlocked.CompareExchange(ref _headers, made, current), current))
            {
                return made;
            }
        }
    }
}

// As Java's doSend: the headers turn read-only, then are read for the send. Null: no headers object, so no headers.
internal RecordHeaders? SealHeaders()
{
    while (true)
    {
        RecordHeaders? current = Volatile.Read(ref _headers);
        if (current is null)
        {
            if (Interlocked.CompareExchange(ref _headers, RecordHeaders.SentWithNone, null) is null)
            {
                return null;
            }

            continue;
        }

        if (ReferenceEquals(current, RecordHeaders.SentWithNone))
        {
            return null;
        }

        current.SetReadOnly();
        return current;
    }
}

// The headers object if the record has one, without making one: what a mock sends.
internal RecordHeaders? ExistingHeaders =>
    Volatile.Read(ref _headers) is { } h && !ReferenceEquals(h, RecordHeaders.SentWithNone) ? h : null;
…
result = unchecked((31 * result) + OwnHeaders.GetHashCode());

// SPR.Serialize (SerializeAsync the same, with AsyncSerializerCall's InnerWithHeaders / WithHeaders)
RecordHeaders? headers = !mock && (keyWithHeaders is not null || valueWithHeaders is not null)
    ? record.OwnHeaders          // a headers form gets the record's own headers
    : null;                      // SerializeField takes IHeaders? and reads it only for a headers form
// … the two serializers, unchanged …
// As Java's doSend, the headers turn read-only once the serializers ran, then are read; the mocks leave them writable.
headers = mock ? record.ExistingHeaders : record.SealHeaders();
return new SerializedProducerRecord(record.Topic(), record.Partition(), record.Timestamp(), keyBytes, valueBytes, headers);

// RH: the marker
internal static readonly RecordHeaders SentWithNone = ReadOnlyEmpty();
```

The seal moves from the three producer lines (`KafkaProducer.cs:192-193`, `AsyncKafkaProducer.cs:260-261`, `:287`) to
the end of `Serialize` / `SerializeAsync` for `mock: false`, so "make read-only" and "read what to send" are one step,
as in Java's `doSend` (`setReadOnly(record.headers())`, then `record.headers().toArray()`). A throw from a serializer
still skips it. The tests that call `Serialize` directly with `mock: false` check no read-only state afterwards
(`PublicUserHeaderTests.cs:121-122`, `AsyncProducerAwaitedSerializerTests.cs:102-115`, `:125-131`,
`ConsumeThenProduceZeroCopyTests.cs:84-89`).

The harness's serializers have no headers form: `ByteArraySerializer` is only `ISerializer<byte[]>`
(`Common/Serialization/ByteArraySerializer.cs:23`), and `AsyncByteArraySerializer` calls it as a built-in
(`Common/Serialization/AsyncByteArraySerializer.cs:28`; `Internal/AsyncSerializerCall.cs:29-33`). So on the harness
path no headers object is ever made.

## 7. Change 4 — wake waiting threads only when a thread waits

### 7.1 What happens today

When a future completes, `Complete` (`FS:102-125`) and `Fail` (`FS:409-434`) call `Monitor.PulseAll(owner)` inside the
lock (`FS:120`, `FS:429`), for every send's future, even when no thread waits on it. In the perf harness no thread
does: each send has a callback, and nobody calls `Get()`.

`PulseAll` needs a SyncBlock, so the runtime makes one for the future, and the GC cleans it up when the future dies. A
micro-benchmark in the client image measured about 32 ns more than the lock alone per call on a fresh object, plus about
11 ns of GC clean-up per dead object: at 430k records/s, about 14 ms/s on the core I/O thread and about 5 ms/s of GC
pause (ALLOC, "Top easy wins"; benchmark source `…/scratchpad/m27/alloc/syncblock/Program.cs`). These are estimates:
the SyncBlock is inferred from the timing, not observed in the producer.

### 7.2 Who waits

The only `Monitor.Wait` on a future is the blocking `Get` (`FS:527-563`, the wait at `FS:560`), reached by `Get()`,
`Get(TimeSpan)` and `Get(CancellationToken)` (`FS:145-199`, `FS:585-607`). The async `Get` uses a
`TaskCompletionSource`, completed in `Settled` (`FS:436-459`), not `Monitor.Wait`. A cancellation token wakes a waiter
with its own `PulseAll` (`FS:47-53`, registered at `FS:597`); that stays as it is.

### 7.3 The fix

Add one flag, `_waitedOn`, to `FutureState`. A `Get` sets it, under the lock, right before it sleeps. `Complete` and
`Fail` pulse only when it is set. No count is needed: a future completes at most once (`FS:109-112`, `FS:417-420`), and
one `PulseAll` wakes every sleeper.

Waiting side, before (`FS:533-561`, trimmed) and after:

```csharp
lock (owner)
{
    if (_state != Pending)
    {
        return true;
    }
    // … cancellation and timeout checks …
    _waitedOn = true;            // new: under the same lock, right before the wait
    Monitor.Wait(owner, wait);
}
```

Completing side, before (`FS:107-121`, trimmed) and after:

```csharp
lock (owner)
{
    if (_state != Pending)
    {
        return false;
    }

    _value = value;
    _state = Succeeded;
    // …
    if (_waitedOn)               // new; was an unconditional Monitor.PulseAll(owner)
    {
        Monitor.PulseAll(owner);
    }
}
```

### 7.4 Why no wake-up is ever lost

Both blocks run under the same lock, so they never overlap. Only two orders exist:

| Order | The `Get` thread | The completing thread | Result |
|---|---|---|---|
| `Get` first | lock; state is Pending; set `_waitedOn`; `Monitor.Wait` (which releases the lock and starts sleeping in one step) | lock; set the state; `_waitedOn` is true → `PulseAll` | the `Get` wakes and sees the result |
| Complete first | lock; the state is no longer Pending → return at once | lock; set the state; `_waitedOn` is false → no pulse | the `Get` never sleeps |

A `Get(TimeSpan)` that gave up leaves the flag set; the later completion then pulses with nobody asleep, which is
harmless. Futures with a value source (the admin client) wait in 100 ms slices anyway (`FS:545`).

### 7.5 Size

`FutureState` today has ten fields: six references, one `int` and three `bool`s, 56 B, and the engine object is 72 B
(`dotnet/tests/Confluent.Kafka.UnitTests/KafkaFutureEngineSizeTests.cs:35-38`, field list `FS:55-75`). A fourth
`bool` should fit in the padding beside the `int` (4 + 4 × 1 = 8 bytes), so the engine should stay 72 B. This is
expected from the field sizes, not verified; the size test asserts 72 B exactly in a 64-bit process and fails if it grows.

## 8. Out of scope

| Item | Why not now |
|---|---|
| Slim or merge `DeliveryState` (112 B) and the send's future (72 B) | Medium work: touches every future engine and the mock and failure paths. Both are in flight, so this is where most promoted bytes are (ALLOC "Medium"). A later stage. |
| Pool `DeliveryState` | Hard: a state could be reused while the mock and failure paths still hold it (`DR:213-227`, `DS:228-261`). |
| `RecordMetadata` (56 B) | A public sealed class, required by `ICallback.OnCompletion` and as the future's value (`Producer/RecordMetadata.cs:27`); removing it needs an API change. |
| `ProducerRecord` (72 B) and `V3Delivery` (32 B) | Made by the harness through the public API: user code (`V3Backends.cs:110`). |

## 9. Expected effect (expectation, not a measurement)

| | Today (ALLOC) | After (expected) |
|---|---|---|
| Bytes per record, sync, 1 KiB | 520 B (8 objects) | 344 B (5 objects): −112 topic, −32 closure, −32 headers |
| On the core I/O thread | 200 B (3 objects) | 56 B (1 object, the `RecordMetadata`), one P/Invoke and one UTF-8 decode fewer, no `PulseAll` |
| On the caller's thread | 320 B | 288 B |
| Promoted out of gen0 | 374–379 B | up to 112 B less, if the topic string is promoted as ALLOC infers ("nepotism": a young object stored into an older one is kept alive by the next young-only GC) |

What this should do to the GC: about a third fewer bytes allocated, so gen0 GCs should come about a third less often,
and fewer promoted bytes should mean fewer gen1 and gen2 GCs. Whether that shows as msg/s is for the runs to say.
Server GC's +11% shows how much GC pressure can matter here; it is not a prediction. The async producer was not
traced; it runs the same code for all four changes, so similar savings are expected there, not measured.

## 10. Tests

**Baseline.** The Actor runs the whole suite first and reports it (Stage 4: net10.0 10280 passed, 0 failed, 50
skipped; NetStandard 10278 / 0 / 50; integration 54 / 54; P4 PLAN:306-309). After the change a failure is fixed or
reported, never edited away.

### 10.1 Existing tests that cover each change

| # | Test | What it shows |
|---|---|---|
| 1 | `PublicProducerSendStringTests.Send_ANonAsciiTopicAndHeaderKey_IsSent` (`:155-170`) | a non-ASCII topic comes back equal (it has an emoji, a surrogate pair, so it takes the fallback) |
| 1 | `PublicProducerSendStringTests.Send_ATopicAndHeaderKeyWithAnUnpairedSurrogate_IsSent` (`:172-191`) | `"t?u"` on the mocks: the fallback keeps it (D1 (a)) |
| 1 | `ProducerSyncDeliveryCallbackTests.EachRecord_ReachesItsOwnCallbackAndFuture_InsideSend` (`:46`) | a refused record's callback, inside `Send`, sees its own topic |
| 1 | `PublicProducerDeliveryAllocationBudgetTests` (`:64-133`) | the mocks' completion thread: today 136 B (the `RecordMetadata` 56 + the topic 80, `:52-55`); expected 56 B |
| 2 | `ProducerSyncDeliveryCallbackTests` chain tests (`:87-160`), `PublicProducerAsyncDeliveryCallbackTests` | the hand-over path (`HandToChain`) keeps its order |
| 3 | `PublicProducerRecordTests` (constructors `:67-108`, `ToString` `:282-317`, `Equals`/hash `:319-510`, `:558-600`) | the constructors, equality, hash and text |
| 3 | `PublicProducerSendHeadersTests` (`:53-180`) | sealed after a `KafkaProducer` send, writable after a serializer failure, a sent record sent again, the mocks leave a header-less record writable (`:151-180`) |
| 3 | `PublicUserHeaderTests`, `AsyncProducerAwaitedSerializerTests` (`:54-115`) | a headers-form serializer gets the record's own headers; read-only after |
| 3 | `ProducerRecordBuildTests.BuildRecord_WithoutHeaders_HasNone_AndJavasNullsForTheUnsetFields` | null or empty headers build with the no-headers constructor |
| 3 | `PublicProducerHeadersAllocationTests` (`:52-121`) | unchanged: both records are built once, outside the measured window (`:58-59`, `:112-121`) |
| 3 | The send budgets (`PublicSyncProducerSendAllocationBudgetTests`, `PublicProducerSendAllocationBudgetTests`, `PublicProducerDeliveryCallbackAllocationBudgetTests`) | build a record per send inside the window, so each should drop by 32 B (§10.3) |
| 4 | `KafkaFutureTests` / `AsyncKafkaFutureTests` over `KafkaFutureTestBase` (Java's `KafkaFutureTest`: `TestCompletingFutures*` `:133-178`, `TestGetTimeoutReading` `:529`, `TestWaitingTaskCancellationLeavesTheFuture` `:582`), `PublicKafkaFutureTests`, `PublicSyncProducerKafkaFutureTests` | completion from another thread, timeouts, tokens |
| 4 | `KafkaFutureEngineSizeTests` (`:55-87`) | the engine stays one 72 B object |

The `TestCompletingFutures*` tests complete from another thread, but they do not make sure the waiter is already asleep
first, so they may not hit the pulse. New test 7 does.

### 10.2 New tests

1. **The metadata topic is the record's own string** (`ReferenceEquals(record.Topic(), metadata.Topic())`), on
   `MockProducer` and `AsyncMockProducer` (the `Arrive` path) and on `KafkaProducer` over an unreachable broker (the
   callback runs inside `Send` through `ArriveSync`). Proves no decode.
2. **A per-record budget on the `ArriveSync` path**, which no test measures today (ALLOC, "Cross-check"). Sync
   `KafkaProducer`, unreachable broker, a small `max.block.ms`: each send is refused inside `Send`, so its callback runs
   on the caller's thread through `ArriveSync` and `RunNowOrHand`. Measure the caller thread's bytes per send (best of
   N, as the other budget files do) and assert the measured value plus less than one object. The Actor prints the
   number on the tip first, then after the change: it should drop by the topic string and the closure.
3. **`Headers()` of a record built without headers**: never null; `ReferenceEquals` across calls; and 8 threads calling
   it at once for the first time all get the same instance.
4. **A header-less record, never touched, sent by `KafkaProducer` and by `AsyncKafkaProducer`** (fast path and awaited
   path): afterwards `Headers()` is read-only, `Add` throws `IllegalStateException` with "RecordHeaders has been
   closed.", and `ToString` shows `isReadOnly = true`. On a serializer failure it stays writable. On the mocks it is
   writable (the existing `:151-180` tests cover this).
5. **A headers-form serializer on a header-less record**: it gets `record.Headers()` (same instance), its added header
   is in the native record (`ProducerRecordBuildTests` helpers), and the headers are read-only after.
6. **Equality, hash and text**: a header-less untouched record equals one built with `headers: Array.Empty<IHeader>()`,
   hashes the same and prints the same, before and after a `KafkaProducer` send; and the seal-versus-create race (one
   thread calls the internal `SealHeaders`, another `Headers()`, many rounds) always ends with one read-only instance.
   `Headers()` never returns the marker, and the marker is read-only.
7. **A sleeping `Get` is woken**: a thread calls `Get()`; the test waits until that thread is asleep
   (`ThreadState.WaitSleepJoin`), then completes the future; the `Get` returns within the deadline. Also with
   `CompleteWithError`, `Get(TimeSpan)`, `Get(CancellationToken)`, four sleepers at once, and a `Get(TimeSpan)` that timed
   out before a later completion and a later `Get()`. On `KafkaFutureImpl` and on a send's future (`ForSend`).
8. **A header-less record costs one object**: `new ProducerRecord<byte[], byte[]>(topic, value)` allocates exactly the
   record (72 B in a 64-bit process), measured as `KafkaFutureEngineSizeTests` measures.

No existing test is rewritten.

### 10.3 Existing tests to edit (your approval, D3)

These budget tests check "at most N bytes", so they keep passing with fewer bytes. But then they stop catching a
regression of up to the bytes saved. Tightening them edits existing tests. Each new number is the measurement plus the
slack the file already uses; the "after" figures below are expected from ALLOC's object sizes, and the Actor sets each
constant from the number the test prints.

| Test file:line | Today | Measured today | Expected after | New constant |
|---|---|---|---|---|
| `PublicSyncProducerSendAllocationBudgetTests.cs:91` | 288 | 288 | 256 | 256 |
| `PublicProducerSendAllocationBudgetTests.cs:57` (fast path) | 480 | 472 (`:54-56`) | 440 | 448 |
| `PublicProducerSendAllocationBudgetTests.cs:62` (awaited) | 544 | 472 (`:59-61`) | 440 | 512 |
| `PublicProducerSendAllocationBudgetTests.cs:66` (awaited, Debug) | 1232 | 1160 (`:64-65`) | 1128 | 1200 |
| `PublicProducerDeliveryCallbackAllocationBudgetTests.cs:60` | 480 | 472 (`:56-59`) | 440 | 448 |
| `PublicProducerDeliveryAllocationBudgetTests.cs:55` | 152 | 136 (`:52-54`) | 56 | 72 |

Plus the comments beside them that list "the record's RecordHeaders" or "its topic string, 80 B", and the comment
"its ten fields, 56 B" in `KafkaFutureEngineSizeTests.cs:35` (the 72 B constant stays). Under D1 (b) only:
`PublicProducerSendStringTests.cs:188` `"t?u"` becomes the lone-surrogate string.

**Other checks.** `dotnet format --verify-no-changes`; the net462 build (`CL` §7); the gate `make -C dotnet verify`.

## 11. Rule and doc texts

As in Stages 3 and 4 (P4 PLAN:279-280), the Actor drafts these in the last step, after the runs, and you approve the
wording before they are committed.

| Text | Today | Needs |
|---|---|---|
| `FM:624` (§A3 table) | "`RecordMetadata_topic`, other getters … `Utf8Marshal.PtrToString`" | the delivered metadata's topic is the record's own string; `RecordMetadata_topic` is read only for a topic with a surrogate |
| `FM:661` (§A3 tests) | "A non-ASCII value round-trips through topic (in → out)" | say which topics read the core's copy |
| `FM:1123` (§A6, async callback) | "The trampoline copies the borrowed metadata and error" | maybe "(its topic is the record's own)" |
| `FM:1068` (§A6) | "no closure, no captured public record" | nothing: the change makes this true on the `ArriveSync` path too |
| `CL:1304-1306` (§4 Futures) | "The engine synchronizes on the future object itself … do not lock on a future" | add that a completion pulses only a `Get` that waits, so user code waiting on a future object is not woken |
| `CL:875` (§3 Strings) | "a result whose key the core names shows that `?`" | nothing under D1 (a); under D1 (b), the metadata's topic is the record's own string |
| `CL:250`, `CL:857`, the `Headers()` XML doc (`PR:211-219`) | read-only once a `KafkaProducer` sends it; empty when there were none | nothing: still true |
| `RH:31` (code comment) | "so a record without headers costs one object" | in the code commit: "costs none until its `Headers()` is read" |

No ledger row is needed under D1 (a): no recorded decision changes. A `design/current/STATUS.md` entry records the stage.

## 12. Files that change

| File | Change |
|---|---|
| `dotnet/src/Confluent.Kafka/Internal/Interop/RecordMetadataMarshal.cs` | `CopyOut` takes the record's topic; reads the core's copy only for a topic with a surrogate |
| `dotnet/src/Confluent.Kafka/Internal/DeliveryState.cs` | `CopyOutcome` passes `_topic` |
| `dotnet/src/Confluent.Kafka/Internal/DeliveryReporter.cs` | `HandToChain` |
| `dotnet/src/Confluent.Kafka/Producer/ProducerRecord.cs` | the lazy `_headers`, `OwnHeaders`, `SealHeaders`, `ExistingHeaders`; `GetHashCode` |
| `dotnet/src/Confluent.Kafka/Common/Header/Internals/RecordHeaders.cs` | the internal `SentWithNone` marker; the field comment |
| `dotnet/src/Confluent.Kafka/Internal/SerializedProducerRecord.cs` | make the headers only for a headers form; seal and read them at the end (`mock: false`), or read the existing ones (mocks) |
| `dotnet/src/Confluent.Kafka/Producer/KafkaProducer.cs`, `AsyncKafkaProducer.cs` | drop the three seal lines (moved into `Serialize`) |
| `dotnet/src/Confluent.Kafka/Internal/FutureState.cs` | `_waitedOn`; pulse only when set |
| `dotnet/tests/Confluent.Kafka.UnitTests/…` | new tests 1–8; the budget edits of §10.3 once approved |
| `dotnet/design/history/M27/P5-fewer-allocations-per-record/PLAN.md` | this plan |
| last step, after your approval | the texts of §11, the STATUS entry |

No Rust, C header, Python or public API change. Commits: changes 1 and 2 with their tests; change 4 with its tests;
change 3 with its tests, on its own so it can be dropped alone (D2); the approved budget edits; the measurement report;
the rule texts; one comment-only commit (`CL` §4 Comments, rule 8).

## 13. What could break

- **Change 1.** If a later core reported a topic other than the record's, the callback would show the record's. Today
  no path does (§4.2). Tests that compare the callback's topic with the record's no longer test the core's copy; they
  still catch a mixed-up record, because each record has its own callback and its own count
  (`ProducerSyncDeliveryCallbackTests.cs:46-60`).
- **Change 2.** Nothing: the same lambda, made later.
- **Change 3.**
  - The marker handed out by mistake would be one object shared by many records. It is never returned by
    `Headers()` or `ExistingHeaders` (test 6), and it is read-only in any case.
  - Two threads using one record at once (one calls `Headers()`, one sends) still end with one object, sealed (the CAS
    moves of §6.2, test 6).
  - The seal moves into `Serialize`. A future caller of `Serialize(mock: false)` that wants writable headers afterwards
    would be surprised; no current caller does (§6.4).
  - `Equals` and `GetHashCode` now make the headers object of a header-less record. That is an allocation off the send
    path, with no visible effect.
- **Change 4.**
  - User code that does its own `Monitor.Wait` on a future object would no longer be woken by its completion. The
    rules already say not to lock on a future (`CL:1304-1306`, ledger 631).
  - If the extra `bool` grows the engine to 80 B, `KafkaFutureEngineSizeTests` fails. The Actor then stops and asks:
    drop change 4, or accept 8 B per future.
  - For a `FutureState<T>` of some value type `T` (admin futures, not the send path) the layout may grow by 8 B. That is
    not measured.
- **The numbers.** Fewer bytes may not give more msg/s if the GC is not what limits the 1 KiB sync run. The runs decide
  (D5).

## 14. How it is measured

The same local A/B as Stages 3 and 4 (P4 PLAN:386-412): 3 Kafka 4.4.0 brokers in Docker, PLAINTEXT; the client on
vCPUs 0–8, the brokers on 9–17; 30 s warmup + 120 s measured; a fresh cluster and topic per run; built with
`cargo xtask perf-cloud build --group dotnet`.

- **Before** = the Stage 4 build at `aaecc8b73`, from its own worktree. `git diff aaecc8b73 a010bd862` changes only
  `dotnet/.claude/rules/ffi-marshalling.md`, `dotnet/CLAUDE.md` and the Stage 4 plan; nothing under `dotnet/src`,
  `dotnet/tests` or `rust` (checked for this plan).
- **After** = this stage's tip.
- **Matrix.** Per value size: Rust sync and async before, Rust sync and async after, librdkafka sync and async once
  (PerfV2 is the same code in both trees) = 6 runs; 100 B and 1 KiB; 3 passes, order alternating = 36 runs (about 2 h).
- **Set aside and run again** a run that gives no result; whose first 2 s of the measured window are below 40% of the
  later rate; or that is more than 15% below both other runs of its cell.
- **GC counters.** In addition, one run per Rust arm with dotnet-counters attached for 30 s of the measured window,
  through `…/scratchpad/m27/run_one_counters.sh` (as `expGC`): Rust sync and async, before and after, 100 B and 1 KiB =
  8 runs (about 25 min; D4). They are kept out of the 36-run table, so counters cannot disturb the A/B numbers.
- **Report.** Per cell: mean msg/s, each run's msg/s, p50 and p99 latency, CPU, after against before for Rust, Rust
  against librdkafka, next to the Stage 4 table. From the counters: bytes allocated per record (the
  `dotnet.gc.heap.total_allocated` rate ÷ the run's msg/s), the GC pause % (`dotnet.gc.pause.time`), and GCs per
  second by generation (each GC counted once, under its highest generation). And each budget test's printed number,
  before and after.

## 15. Decisions for you

**D1 — the topic when it holds a surrogate (§4.3).**
(a) Reuse the record's topic only when it has no surrogate; otherwise read the core's copy, as today. No visible change,
no test or rule edit. (b) Always reuse the record's topic: Java's answer, but `"t?u"` becomes `"t\uD800u"`, which edits
`PublicProducerSendStringTests.cs:188` and `CL:875`. **Recommendation: (a).** (b) is a parity fix for its own change,
not a performance stage.

**D2 — lazy headers (change 3).**
(a) Include it, in its own commit. It keeps every promise of §6.3, and tests 3–6 and 8 check them. (b) Leave it out:
32 B less saved, and `ProducerRecord` is not touched. **Recommendation: (a).** It is the one change to a public class,
so if the Critic or the runs show a problem, its commit is dropped alone.

**D3 — tighten the budget tests (§10.3).**
(a) Set each constant to the new measurement plus the file's own slack, and fix the stale comments. (b) Fix only the
comments; the numbers stay and stop catching a regression of up to 80 B. (c) Leave them all. **Recommendation: (a).**

**D4 — the GC counters runs.**
(a) 8 runs: both sizes, Rust sync and async, before and after. (b) 4 runs: 1 KiB only. **Recommendation: (a).** About
25 minutes more.

**D5 — if the runs show no gain.**
(a) Keep the changes when the counters show fewer bytes per record and less GC pause and msg/s is not lower beyond the
noise: they change no behaviour. (b) Revert them. **Recommendation: (a)**, decided on the report.

## 16. Not verified

- Nothing was built or run for this plan. The behaviour described is read from the code.
- The engine size with the extra `bool` (§7.5) and the record staying 72 B are expected from the field sizes; tests 8
  and `KafkaFutureEngineSizeTests` check them.
- The "after" budget numbers (§10.3) come from ALLOC's object sizes, not from a run of the changed code.
- That the topic string is promoted is ALLOC's inference from the total ("Not verified" there), not a per-type
  measurement.
- The `PulseAll` cost is a micro-benchmark estimate; that the producer makes a SyncBlock per future is inferred from it.
- The async producer's allocations were not traced (ALLOC measured the sync producer only).
- The ~4.3 ms pause after each broker response comes from the brief's packet capture, not re-read here.
- Whether fewer bytes give more msg/s.
