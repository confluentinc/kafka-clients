# M27 Stage 6 — no GCHandle per record in the .NET producers

Status: **agreed** 2026-12-31 (production change, .NET only). Actor and Critic number: N=143. Decisions (§12): D1 (a),
D2 (a), as recommended; 2027-01-01: the turn is kept, Critic 143's five findings are approved (test edits included),
and D3 (a) adds the multi-threaded measurement and gate (§13.1); D4 (agreed 2027-01-01, §16): one shelf per producer,
kept only if the cloud run clears the rule of §16.3.

Branch `dev_prashah_m27_dotnet_perf`, on top of Stage 5 (tip `87a9d5426`). Line numbers are at `87a9d5426`.

| Short | File |
|---|---|
| `DS` | `dotnet/src/Confluent.Kafka/Internal/DeliveryState.cs` |
| `PSM` | `dotnet/src/Confluent.Kafka/Internal/Interop/ProducerSendMarshal.cs` |
| `NP` | `dotnet/src/Confluent.Kafka/Internal/NativeProducer.cs` |
| `DR` | `dotnet/src/Confluent.Kafka/Internal/DeliveryReporter.cs` |
| `FM` | `dotnet/.claude/rules/ffi-marshalling.md` |

## 1. In one paragraph

Every record the producer sends carries a small "ticket" so that, when the record comes back from the Rust
core, .NET can find that record's callback and future again. Today the ticket is a `GCHandle`: a number handed out by
the .NET runtime. The ticket is made on the sending thread and thrown away on the core's I/O thread, and that pattern
makes the runtime stop now and then to sort its pile of returned handles. That sorting is **7% of the I/O thread's
time**, and the I/O thread is what limits the .NET producer in the cloud. This stage replaces the `GCHandle` with our
own numbered shelf. Nothing else changes: same calls to the core, same order, same callbacks, same errors, same API.

## 2. Why: what was measured

| Fact | Value | Source |
|---|---|---|
| I/O thread time spent freeing the `GCHandle` | 8.9% (unbounded), 0.080 µs of the 0.326 µs callback (400k) | call-graph profiles, scratchpad `m27/results/step3cg`, `m27/results/shelfcg` |
| Where inside the free | `GCHandleInternalFree` → `TableFreeSingleHandleToCache` → `TableFullRebalanceCache` → `QuickSort` | same profiles, .NET runtime symbols |
| Local A/B, I/O thread CPU per record at 400k, 2 passes | current 1.124 µs → shelf only 1.056 µs (**−6%**) | scratchpad `m27/results/shelf` |
| Cloud, .NET sync Rust, unbounded 1 KiB (shelf **plus** option A, one run) | 420,837 → 451,694 msg/s (+7.3%); librdkafka control 447,571 → 433,235 | Semaphore `01d5964e`, `a093bee8` |

The shelf alone was not run in the cloud. Locally it is 6 of the 7 points, so the cloud expectation is about +5% (§9).

## 3. Words used in this plan

| Word | Meaning |
|---|---|
| state | The `DeliveryState` object of one record: its user callback (if any) and its future. |
| ticket | A number the record carries through the core (`ProducerRecord__set_opaque`). The core never reads it; it hands it back with the record (`RecordMetadata__opaque`). |
| `GCHandle` | A .NET runtime object that (1) stops the GC from collecting an object and (2) turns it into a number. |
| shelf | The new class `DeliveryShelf`: an array of states. A ticket names a spot on it. Each producer has its own (D4, §16.3); a test makes its own. |
| I/O thread | The Rust core's thread that talks to the brokers. It calls .NET once per record, for the delivery callback. |
| CAS | `Interlocked.CompareExchange`: "set this field to B, but only if it still holds A", in one step no other thread can split. |

## 4. Before: how a ticket works today

```
 sending thread                         Rust core                        core I/O thread
 ──────────────                         ─────────                        ───────────────
 state = new DeliveryState(...)
 h = GCHandle.Alloc(state)    ①
 set_opaque(record, h)  ───────────────▶ record carries h
 send_with_callback(record) ───────────▶ batch ─▶ broker ─▶ ack
                                                              │
                                         callback(metadata) ──┴────────▶ h = RecordMetadata__opaque(metadata)
                                                                         state = GCHandle.FromIntPtr(h).Target  ②
                                                                         run user callback, complete future
                                                                         GCHandle.Free(h)                       ③
```

The code today:

```csharp
// DS:216-221
internal IntPtr Ticket()
{
    _viaSyncHandle = true;
    _self = GCHandle.Alloc(this);                    // ① made on the sending thread
    return GCHandle.ToIntPtr(_self);
}

// DS:364-368, inside OnSyncCompletion (DS:359-375) on the I/O thread
IntPtr ticket = NativeMethods.RecordMetadataOpaque(metadata, ref readErr);
if (ticket != IntPtr.Zero)
{
    ((DeliveryState)GCHandle.FromIntPtr(ticket).Target!).ArriveSync(metadata, error, ref outErr);   // ②
}

// DS:295-298, inside Release (DS:285-300)
if (_self.IsAllocated)
{
    _self.Free();                                    // ③ freed on the I/O thread
}
```

**Why it is slow.** The runtime keeps a small cache of free handles for each thread:

```
 sending thread's cache:  takes, takes, takes ...       → keeps running empty, refills from the main table
 I/O thread's cache:      returns, returns, returns ... → keeps overflowing:
                          the runtime locks the main table and SORTS the returned handles (QuickSort)
```

The handles only ever travel one way, so neither cache helps.

## 5. After: the shelf

```
 sending thread                         Rust core                        core I/O thread
 ──────────────                         ─────────                        ───────────────
 state = new DeliveryState(...)
 t = DeliveryShelf.Put(state)  ①  ── state goes on a free spot, e.g. spot 7, turn 3
 set_opaque(record, t)  ───────────────▶ record carries t
 send_with_callback(record) ───────────▶ batch ─▶ broker ─▶ ack
                                                              │
                                         callback(metadata) ──┴────────▶ t = RecordMetadata__opaque(metadata)
                                                                         state = DeliveryShelf.Find(t)           ②
                                                                         run user callback, complete future
                                                                         DeliveryShelf.Remove(t)                 ③
                                                                            spot 7 is empty again, back on the free list
```

The shelf in a picture:

```
 spot:     0        1        2        3        4        5        6        7      ...
 state:  [ A ]    [   ]    [ B ]    [   ]    [ C ]    [   ]    [   ]    [ D ]   ...
 turn:     1        4        2        6        1        2        5        3     ...   (times the spot was handed out)

 free list (spots nobody uses):  1 → 3 → 5 → 6 → ...

 ticket for D = spot 7, turn 3
```

- **Put** takes the first free spot, raises its turn by one, puts the state there, and returns the ticket
  (spot, turn).
- **Find** goes to the spot and returns the state only if that state's own ticket is exactly this ticket (same spot,
  same turn). Otherwise it returns nothing.
- **Remove** empties the spot and puts it back at the front of the free list.

**Why it is fast:** Put and Remove are each one CAS on one shared number (the front of the free list). Nothing is
sorted, and the runtime is not involved.

**Why the GC cannot lose the state:** a producer's shelf is held by the producer (its `DeliveryReporter`) and, for the
core's side, by the sync callback's `self` `GCHandle` until the producer's destroy (§16.3), so everything on it is
reachable, exactly as a `GCHandle` keeps its object reachable. (The first form, one shelf for the process held by a
`static readonly` field, was replaced by D4.) Remove clears the spot, so once its record is done, the state can be collected.

**Why a "turn":** a spot is reused once it is free. If a ticket ever arrived after its spot had been reused (it must
not; see §6.3), Find sees a different turn and returns nothing, instead of handing over another record's state. Today a
freed `GCHandle` number is also reused by the runtime, but nothing checks it.

## 6. The promises, and why each one holds

### 6.1 No data loss

The shelf never touches a record's bytes. The send path makes the same native calls in the same order; only the
number passed to `ProducerRecord__set_opaque` is different (`PSM:173-177`).

```
 before:  build record → set_opaque(GCHandle number) → send_with_callback → destroy record
 after:   build record → set_opaque(shelf ticket)    → send_with_callback → destroy record
```

### 6.2 Message order is kept

The order of records, and of their callbacks, is decided by the Rust core: it sends a partition's batches in order
and fires each batch's callbacks in record order on its I/O thread (`ProducerBatch.completeFutureAndFireCallbacks`).
.NET then runs each callback right there, or hands it to the chain behind a running async callback (`DR`), exactly as
today. The shelf is only a lookup ("which state is ticket 7/3?"). It does not queue anything, wait for anything or
change when anything runs.

```
 core fires:     r1 → r2 → r3        (one partition, in send order)
 before:         Find via GCHandle → run r1, then r2, then r3
 after:          Find via shelf    → run r1, then r2, then r3        (same thread, same moment)
```

### 6.3 Every callback runs, exactly once

Three things must be true. Each one is today's rule, unchanged:

1. **The state is on the shelf for as long as the core may call back.** Put happens where `GCHandle.Alloc` happened,
   and Remove where `GCHandle.Free` happened, which is inside `Release` (`DS:285-300`). So the shelf time equals
   today's handle time, on every path:

   | Path | Where `Release` runs today (and Remove after) |
   |---|---|
   | Normal delivery or failure from the broker | inside the callback, after the user callback and the future (`DS:489-494`) |
   | Callback handed to the chain (behind an async callback) | when the chain finished it (`Finish`, `DS:566-578`) |
   | `set_opaque` failed, or the record was never built: nothing sent | at once (`NP:405-410`) |
   | The send threw before reaching the core | in the `catch` (`NP:398-402`) |
   | The core refused the record inside the send, callback ran there | inside that callback; `KeepAfterFailure` sees it released (`DS:241-244`) |
   | Send failed, the core still owes the callback (`CallbackOwed`) | kept until the callback fires (`DS:246-250`) |
   | Send failed, callback not owed | kept until the producer's destroy has returned (`DS:228-233`, `NP:1506-1507`) |

2. **`Release` runs once per state.** It is guarded by `Interlocked.Exchange(ref _released, 1)` (`DS:287`), so Remove
   runs once per ticket.

3. **The core calls once per record.** The core's own promise: the callback "fires once per record when the producer
   completes, fails or aborts it" (`rust/src/ffi/producer/callback.rs:23-24`).

### 6.4 No crash

| Where | Why it cannot crash |
|---|---|
| `Find` on the I/O thread | Checks the spot is inside the shelf, the spot is not empty, and the ticket matches. A wrong number gives "nothing", never an exception. `OnSyncCompletion` keeps its catch-all as well (`DS:371-374`). |
| `Put` on the sending thread | Can fail only if memory runs out while growing the shelf. That happens before `set_opaque`, so nothing was sent and no callback is owed; `Send` throws, as `GCHandle.Alloc` does today when memory runs out. |
| Many threads at once | Put and Remove are lock-free: any number of sending threads, the I/O thread and the chain can use them together. Growing takes a lock, about once per 16,384 records in flight. Spots never move, so a reader never sees a spot change place. |
| A ticket that Find does not know | Never expected. `OnSyncCompletion` writes one `Trace.TraceError` line and returns. Today the same mistake would read a freed `GCHandle`: a crash or another record's state. |

### 6.5 Threads: no deadlock, no race

```
 sending thread(s) ──Put──┐
 other producers ───Put───┼──▶  the shelf  ◀──Find, Remove── core I/O thread (callbacks)
                          │                ◀──Remove─────── chain thread (after an async callback)
                          │                ◀──Remove─────── a failed send, the destroy (kept records)
```

- **No deadlock.** Put, Find and Remove take no lock. The one lock (growing, about once per 16,384 records in flight)
  holds no other lock, waits for nothing and calls no user or native code, so no cycle can form. The I/O thread never
  takes it: Find and Remove never grow. (A plain `lock` around Put and Remove would let a sending thread that the
  OS pauses while holding it stall the I/O thread.)
- **Every race, and what happens:**

| Race | What happens |
|---|---|
| Two threads take the front spot at once | One CAS wins; the other reads the list again and takes the next spot. A spot never goes to two records. |
| Put and Remove at once | The same: one CAS wins, the other retries. |
| ABA: A reads "front 5, next 9" and pauses; B takes 5 and 9, then gives back 5 | The version in the free-list word changed, so A's CAS fails and A retries. It is fooled only if A stays paused through 4,294,967,296 changes. |
| A reads the link of a spot another thread just took | The value may be stale; the CAS that would use it fails. Chunks never move or go away, so the read itself is safe. |
| A 32-bit process reads the 64-bit free-list word in two halves ("torn") | The CAS compares all 64 bits in one step, so it fails and the thread retries. `Interlocked.CompareExchange` on a `long` is atomic on 32-bit too. |
| The I/O thread sees a half-set state | The ticket reaches it only through the core, after Put returned; the core's handoff between threads makes the earlier writes visible, as for today's `GCHandle`. |
| A late ticket meets a reused spot | The turn differs, so Find returns nothing (64-bit). On 32-bit (D1) the ticket has no turn, so this check is absent there. |
| Two threads grow at once | Both go through the lock; the second sees free spots and adds nothing. |
| A state finished on two threads | `Release`'s run-once guard: Remove runs once. |
| The turn counter (`++`, not atomic) | Only the spot's owner touches it, between the CAS that hands the spot out and the CAS that takes it back. |

The free-list version protects the shelf on every platform (it lives in a 64-bit `long`); only the ticket's turn
needs a 64-bit pointer.

## 7. Code

§7 shows the first form, one shelf for the process (`DeliveryShelf.Shared`); D4 (§16.3) replaced it with one shelf
per producer, reached through the reporter and the sync callback's `self`.

### 7.1 New file `Internal/DeliveryShelf.cs`

```csharp
/// <summary>
/// The states of the records in flight through the producer's synchronous callback, each on a numbered spot. A record
/// carries its ticket (the spot and the spot's turn) as its opaque, and the callback finds the state again by it. A
/// static instance roots each state until Remove, as the GCHandle did; spots live in chunks that never move.
/// </summary>
internal sealed class DeliveryShelf
{
    /// <summary>The producers' shelf; a test makes its own, so it can count what is left.</summary>
    internal static readonly DeliveryShelf Shared = new DeliveryShelf();

    private const int ChunkBits = 14;                    // 16,384 spots per chunk
    private const int ChunkSize = 1 << ChunkBits;
    private const int ChunkMask = ChunkSize - 1;

    private sealed class Chunk
    {
        internal readonly DeliveryState?[] States = new DeliveryState?[ChunkSize];
        internal readonly int[] Next = new int[ChunkSize];      // free-list links
        internal readonly int[] Turns = new int[ChunkSize];     // times each spot was handed out
    }

    private readonly object _growLock = new object();
    private Chunk?[] _chunks = new Chunk?[4];                   // doubled when full; old chunks are copied over
    private int _chunkCount;

    // Low 32 bits: the first free spot (-1 when none). High 32 bits: a version, raised by every change, so a CAS
    // that read the list before another thread changed it fails and retries. A 64-bit long on every platform.
    private long _free = Pack(-1, 0);

    internal IntPtr Put(DeliveryState state)
    {
        while (true)
        {
            long head = Volatile.Read(ref _free);
            int spot = (int)head;
            if (spot < 0)
            {
                Grow();
                continue;
            }

            Chunk chunk = ChunkOf(spot);
            int next = Volatile.Read(ref chunk.Next[spot & ChunkMask]);
            if (Interlocked.CompareExchange(ref _free, Pack(next, Version(head) + 1), head) == head)
            {
                int turn = ++chunk.Turns[spot & ChunkMask];     // only this thread owns the spot now
                Volatile.Write(ref chunk.States[spot & ChunkMask], state);
                return (IntPtr)TicketOf(spot, turn, IntPtr.Size == 8);
            }
        }
    }

    internal DeliveryState? Find(IntPtr ticket)
    {
        int spot = SpotOf((long)ticket, IntPtr.Size == 8);
        if (spot < 0 || spot >= Volatile.Read(ref _chunkCount) << ChunkBits)
        {
            return null;
        }

        DeliveryState? state = Volatile.Read(ref ChunkOf(spot).States[spot & ChunkMask]);
        return state is not null && state.TicketValue == ticket ? state : null;
    }

    internal void Remove(IntPtr ticket)
    {
        int spot = SpotOf((long)ticket, IntPtr.Size == 8);
        Chunk chunk = ChunkOf(spot);
        Volatile.Write(ref chunk.States[spot & ChunkMask], null);
        while (true)
        {
            long head = Volatile.Read(ref _free);
            Volatile.Write(ref chunk.Next[spot & ChunkMask], (int)head);
            if (Interlocked.CompareExchange(ref _free, Pack(spot, Version(head) + 1), head) == head)
            {
                return;
            }
        }
    }

    // The ticket, never 0 ("no ticket"): (turn << 32) | (spot + 1) where a pointer has 64 bits, spot + 1 where it has
    // 32 (D1). `wide` is a parameter so that tests check both forms on a 64-bit machine.
    internal static long TicketOf(int spot, int turn, bool wide) =>
        wide ? ((long)turn << 32) | (uint)(spot + 1) : spot + 1;

    internal static int SpotOf(long ticket, bool wide) => wide ? (int)(uint)ticket - 1 : (int)ticket - 1;

    // Grow: under _growLock, if the list is still empty, add one chunk (doubling _chunks first when it is full),
    // link its spots, publish _chunkCount, then CAS the chunk's spots onto the front of the free list.
    private void Grow() { /* as described */ }

    private Chunk ChunkOf(int spot) => Volatile.Read(ref _chunks)[spot >> ChunkBits]!;

    private static long Pack(int spot, int version) => ((long)(uint)version << 32) | (uint)spot;

    private static int Version(long head) => (int)(head >> 32);

    // Tests only: how many spots hold a state. Walks the shelf; never called by the producer.
    internal int CountInUse() { /* as described */ }
}
```

The 32-bit form exists because the package ships `runtimes/win-x86/native`, so any 32-bit Windows process (`net462`,
`net10.0` or another target) runs the binding, and there a pointer has no room for the turn.

### 7.2 `DeliveryState.cs`: four small edits

```csharp
// field: one field, two uses, so the object does not grow (Stage 5's allocation budgets stay)
- private GCHandle _self;
+ private IntPtr _ticket;    // a mock's GCHandle as a number, or the producer's shelf ticket (_viaSyncHandle)

+ internal IntPtr TicketValue => _ticket;

  // Ticket(): the producer's sync path
- _self = GCHandle.Alloc(this);
- return GCHandle.ToIntPtr(_self);
+ _ticket = DeliveryShelf.Shared.Put(this);
+ return _ticket;

  // Register(): the mocks keep their GCHandle, stored as a number
- _self = GCHandle.Alloc(this);
- ... CallbackNew(GCHandle.ToIntPtr(_self), ...)
+ _ticket = GCHandle.ToIntPtr(GCHandle.Alloc(this));
+ ... CallbackNew(_ticket, ...)

  // Release(): still inside the run-once guard
- if (_self.IsAllocated) { _self.Free(); }
+ IntPtr ticket = _ticket;
+ _ticket = IntPtr.Zero;
+ if (ticket != IntPtr.Zero)
+ {
+     if (_viaSyncHandle) { DeliveryShelf.Shared.Remove(ticket); }
+     else { GCHandle.FromIntPtr(ticket).Free(); }
+ }

  // OnSyncCompletion(): find through the shelf
- ((DeliveryState)GCHandle.FromIntPtr(ticket).Target!).ArriveSync(metadata, error, ref outErr);
+ DeliveryState? state = DeliveryShelf.Shared.Find(ticket);
+ if (state is null)
+ {
+     Trace.TraceError(UnknownTicket);   // never expected: the core calls once per record
+     return;
+ }
+ state.ArriveSync(metadata, error, ref outErr);
```

Nothing else in `src` changes. `ProducerSendMarshal`, `NativeProducer`, `DeliveryReporter`, the async producer and the
mocks keep their code.

## 8. Out of scope

- **Option A** (passing the metadata values as callback arguments): a C ABI change, about 1 more point. Held for the
  batch delivery design.
- **Batch delivery** (one jump into .NET per batch): its own design.
- **The async producer's hand-over `GCHandle`** (`AsyncDeliveryState._handOver`): one per async send, but mostly made
  and freed on the same thread, which the handle cache handles well. Not measured as a cost.
- **The mocks' per-record `GCHandle`** (`Register`): not on a measured path.
- The consumer.

## 9. Expected effect (expectation, not a measurement)

| Where | Expected |
|---|---|
| I/O thread CPU per record, local 400k | about −0.07 µs (−6%), as the prototype measured |
| Sending thread CPU per record | about −0.01 µs (the `GCHandle.Alloc` goes) |
| Cloud, .NET sync Rust, unbounded 1 KiB | about +5% msg/s (the I/O thread is its limit) |
| Cloud, .NET async Rust | about the same msg/s (its limit is the sending side), latency a little lower |
| Bytes per record | unchanged (no field added; the shelf grows to the peak in flight once: about 256 KiB per 16,384 records) |

## 10. Tests

### 10.1 Existing tests that already cover the promises (they must stay green, unchanged)

| Promise | Tests |
|---|---|
| Each record reaches its own callback and future | `ProducerSyncDeliveryCallbackTests.EachRecord_ReachesItsOwnCallbackAndFuture_InsideSend` |
| Order behind an async callback | `ProducerSyncDeliveryCallbackTests.MixedCompletions_BehindARunningAsyncCallback_RunInCompletionOrder`, `ARecordSentBeforeTheFirstAsyncCallback_…_WaitsBehindIt` |
| Failure paths: kept, released, owed | `DeliveryStateFailureTests` (all), `ProducerSyncDeliveryCallbackTests.AThrowingCallbackDuringARefusalInsideSend_LeavesNoKeptState` |
| No leak, no early free | `PublicProducerSendWithCallbackTests` (`AssertAlive` / `AssertCollected`), `PublicProducerSendSynchronousThrowTests`, `PublicProducerFirstStageTests` |
| In-callback calls, close and flush | `ProducerInCallbackBrokerTests` (all), `ProducerSyncDeliveryCallbackTests` close and flush tests |
| Allocation budgets (Stage 5) | the six budget tests: must pass with their current numbers |

No existing test reads `_self` or depends on the ticket being a `GCHandle` (searched `dotnet/tests`), so none is
edited.

### 10.2 New unit tests, `DeliveryShelfTests.cs`

Each test makes its own `DeliveryShelf`, so tests running in parallel (`AssemblyInfo.cs`:
`DisableTestParallelization = false`) cannot disturb its counts.

| # | Test | Proves |
|---|---|---|
| 1 | Put, then Find, gives the same state; a ticket is never 0 | the basic round trip |
| 2 | After Remove, Find of the old ticket gives nothing, **also after the spot was reused** by another state | the turn check (§5) |
| 3 | Find of 0, of a negative spot, of a spot past the shelf, of a random number: nothing, no exception | no crash (§6.4) |
| 4 | Put 50,000 states: all tickets differ, all found; Remove all; Put 50,000 again: no new chunk | growth and reuse |
| 5 | 8 threads, 1,000,000 Put/Remove each, half the Removes on a different thread than the Put (as producer and I/O thread); every holder checks Find gives itself before Remove | no spot is ever given to two records at once |
| 6 | A state on the shelf survives `GC.Collect` (a `WeakReference` stays alive); after Remove it is collected | the GC promise (§5) |
| 7 | `CountInUse()` is 0 after test 5 | nothing left behind |
| 8 | 16 threads start together on an **empty** shelf and Put 20,000 states each (so several grow it at once), then Remove them all: every ticket differs, every Find is right, `CountInUse()` ends at 0 | the grow lock and the publication of new chunks (§6.5) |
| 9 | `TicketOf` / `SpotOf` round trip in **both** forms (`wide` true and false): spots 0, 1, 16,383, 16,384, 2,000,000; turns 0, 1, `int.MaxValue`, -1, `int.MinValue` (the counter wraps); no ticket is 0 | the 64-bit and the 32-bit ticket (D1) on a 64-bit machine |

Tests 5 and 8 run on **arm64** (the laptop; arm64 reorders memory more freely, so it is the stricter check) and on
**x64** (CI's Linux x64, or an `linux/amd64` container locally). The required CI job `verify-dotnet (Windows x86)`
runs the whole unit suite in a 32-bit process on a master build (a pull request runs the selected tests;
`.semaphore/semaphore.yml:830-832`, listed in `REQUIRED_CI_JOBS`), so
test 2 asserts the turn check only where a pointer has 64 bits, and D1's behaviour where it has 32 (finding 143-1);
test 9 checks both ticket forms on any machine. A tenth test, a short free list (all but 16 spots held) under 8
threads, catches a free list without its version every time (finding 143-3). (An earlier draft of this plan said no CI job runs 32-bit; that was
wrong.)

### 10.3 New broker tests, in `KafkaProducerBrokerTests.cs`

**`EveryRecord_ReachesItsCallbackOnce_InSendOrderPerPartition_AndIsConsumedOnce`**, for `KafkaProducer` and
`AsyncKafkaProducer` (`[Theory]`):

```
 4 sending threads × 25,000 records, 12 partitions, a callback on every record
 each value = (thread, sequence number)

 check 1: every record's callback ran exactly once                     → no lost or double callback
 check 2: each callback got its own record (its metadata's partition
          and offset are where the consumer later finds that value)    → no mixed-up state
 check 3: per (thread, partition), callback offsets rise in send order → order kept
 check 4: a consumer reads all 100,000 values once, per (thread,
          partition) in send order                                     → no data loss, order kept
 check 5: after Close, the producer's own shelf holds 0 states
          (D4, §16.3; first written against a process-wide shelf)     → every ticket returned
```

(The producer uses Java's defaults, idempotence on, so per-partition order is a promise.)

**`Close_WithRecordsInFlight_RunsEveryCallbackOnce_AndCompletesEveryFuture`** (added with D4), for both producers:
1,000 records with a callback each, held in one batch (`linger.ms` 60000), then `Close()` with no flush. It requires
that records were still in flight when the close began, then that every callback ran once and every future is done and
did not fail: the one test of a close with records buffered, and the one that catches the shelf's `self` handle freed
before the destroy.

## 11. Rule and doc texts

| File | Change |
|---|---|
| `FM` §A6, "The producer's synchronous `Callback_t`" (`FM:947-953`) | "Each record carries its state's `GCHandle` as its opaque" → "its state's shelf ticket (`DeliveryShelf`: spot and turn), an integer id the core never reads (§0.1)" |
| `FM` §A6, "Rule (both forms)" (`FM:983-984`) | the record's opaque is a shelf ticket; the mocks' `self_` stays a `GCHandle` |
| `FM` §A6, "The opaque's lifetime" (`FM:1003-1007`) | "a `GCHandle` … freed" → "a shelf spot … removed", same moments |
| `FM` §A6 test list, "`GCHandle` balance" (`FM:1128-1129`) | adds: the shelf is empty after a burst and `Dispose` |
| `FM` §0.1 table (`FM:76`) | adds "the producer's record ticket (M27/P6)" as the second use of an integer id in a `void *` slot |
| `dotnet/design/current/STATUS.md` | the M27/P6 entry, once done |
| Ledger row 654 (outside the repo, the owner adds it) | "The producer's record opaque: a shelf ticket, not a `GCHandle`", D1 recorded |

## 12. Decisions for you

**D1 — 32-bit Windows processes (any target framework on `win-x86`).**
(a) The same shelf, with a ticket that is the spot number only: a ticket that arrived after its spot was reused would
not be caught there. The core calls once per record, and today's `GCHandle` is not checked either.
(b) Keep the `GCHandle` on 32-bit: two code paths, both tested.
**Recommendation: (a).** One code path; 64-bit (every other platform) gets the check.

**D2 — when to keep it.**
(a) Keep the change when the local I/O thread CPU per record falls and msg/s is not lower beyond noise; then one cloud
run as the headline. (b) Keep only if the cloud run shows a gain.
**Recommendation: (a).** It removes work and changes no behaviour; one cloud run is ±3%.

**D3 — multi-threaded use (asked by the owner, 2027-01-01).** A producer is used from many threads, and an
application may run several producers; `GCHandle` gives each thread its own handle cache, while the shelf has one free
list for the whole process. (a) Measure it (§13.1) and require that no multi-threaded case is worse than with the
`GCHandle`; if one is, stop and bring options (one shelf per producer, or several free lists) before continuing.
**Agreed: (a).**

**D4 — after the D3 measurement (§16).** One shelf per producer, accepting about +0.5 points of GC pause with one
producer as a known trade-off, and the cloud run decides whether Stage 6 stays (§16.3). **Agreed 2027-01-01.**

## 13. How it is measured

- **Before:** Stage 5 at `87a9d5426`. **After:** this stage's tip. Built with `cargo xtask perf-cloud build --group
  dotnet`, each in its own worktree.
- **Local I/O CPU per record** (the number this stage moves): .NET sync Rust, 400k msg/s, keyed 1 KiB, RF1, `perf` on
  the client CPUs for 30 s, before and after, 2 passes in mirrored order (4 runs), as the prototype A/B
  (`scratchpad m27/run_shelf.sh`).
- **Local msg/s, no regression:** sync and async, 1 KiB and 100 B, before and after, 3 passes in alternating order
  (24 runs, about 75 min), with Stage 5's set-aside rules (P5 PLAN §14).
- **GC counters:** one run per Rust arm with dotnet-counters attached for 30 s of the measured window, as Stage 5 did
  (`…/scratchpad/m27/run_one_counters.sh`): sync and async, 1 KiB and 100 B, before and after (8 runs). Reported: GC
  pause %, GCs per second by generation, bytes allocated per record.
- **Cloud:** one run of `run-perf-tests-cloud`, 1 KiB unbounded, the four .NET arms, at the tip.
- **Report:** the per-record CPU before and after; msg/s, p50 and p99 per cell; the GC
  counters; the §13.1 tables; the cloud table next to Stage 5's.

### 13.1 Multi-threaded and multi-producer (D3)

The perf harness sends from one thread on one producer, so two scratch programs (in the scratchpad, not the repo)
cover the rest:

1. **Contention benchmark** (shelf against `GCHandle`, no broker). Pairs of threads: one thread makes tickets
   (`Put` / `GCHandle.Alloc`) and hands them to its partner, which reads and frees them (`Find` + `Remove` /
   `FromIntPtr` + `Free`), as a sending thread and the core's I/O thread do. 1, 2, 4, 8 and 16 pairs, all on the one
   shared shelf; each cell 5 runs of 10 s. Reported: tickets per second in total and ns per ticket.
2. **End-to-end** (before = Stage 5, after = this stage; local brokers, keyed 1 KiB, RF1, 30 s warmup + 60 s): one
   producer sent to from 1, 2, 4 and 8 threads, and 2 and 4 producers with one sending thread each, every record with
   a callback. 2 passes, order alternating. Reported: total msg/s, client CPU and CPU per record, p50 / p99 latency.

**Gate (D3):** in every cell of both, "after" is not worse than "before" (`GCHandle`) beyond the spread of its own
runs. Otherwise the stage stops for a decision.

## 14. Files that change

| File | What |
|---|---|
| `dotnet/src/Confluent.Kafka/Internal/DeliveryShelf.cs` | new (§7.1). Not a Java class: the binding's map from a ticket to a state (DoD #7) |
| `dotnet/src/Confluent.Kafka/Internal/DeliveryState.cs` | §7.2 |
| `dotnet/tests/Confluent.Kafka.UnitTests/DeliveryShelfTests.cs` | new (§10.2) |
| `dotnet/tests/Confluent.Kafka.IntegrationTests/KafkaProducerBrokerTests.cs` | the new broker test (§10.3) |
| `FM`, `STATUS.md` | §11 |

Commits (local only, author `prashah`): 1. this plan; 2. the shelf, `DeliveryState` and the unit tests; 3. the broker
test; 4. the rule texts.

## 15. What could break

- **A free-list bug** would give one spot to two records: a callback would run on the wrong record. Test 5 runs a
  million cross-thread Put/Remove pairs per thread, checking each holder owns its spot; the broker test checks every
  callback against the consumed record.
- **A missed Remove** would keep states alive (a leak). Test 7 and broker check 5 count what is left.
- **The version wrapping**: the free list's CAS could be fooled only if a thread stalled for 4,294,967,296 changes
  between reading and swapping. That is the standard limit of this technique.
- **More states in flight than memory allows**: as today with `GCHandle`, sending then fails with out-of-memory,
  before the record reaches the core.

## 16. Measured for D3, and the per-producer shelf (D4)

All runs local (3 brokers in Docker, client on vCPUs 0–8, brokers on 9–17); before = Stage 5 `87a9d5426`, after =
Stage 6 `8cdbfe125`; scripts and results in the scratchpad (`m27/run_p6_measure.sh`, `run_p6_experiments.sh`,
`run_p6_equal*.sh`, `run_p6_fallback.sh`; `m27/results/p6`, `m27/results/p6exp`). Every run checked that each record's
callback ran exactly once (about 3 billion records, none lost or doubled; 0 lost tickets in the contention runs).

### 16.1 What the shared shelf of §7 gave

| Measure | Result |
|---|---|
| I/O thread CPU per record, 400k, sync 1 KiB keyed, RF1 | 0.897 / 0.896 → 0.837 / 0.852 µs (−5.8%) |
| msg/s, one producer, RF3, 3 passes | sync 1 KiB −4.0% (inside the spread of the "before" runs), async 1 KiB +1.7%, sync 100 B +2.9%, async 100 B +3.7% |
| msg/s, unbounded, 1 producer × 1/2/4/8 threads, 2 and 4 producers | +9.0%, +16.9%, +3.8%, +2.0%, +23.3%, +13.4%; CPU per message lower or equal |
| Contention benchmark, one shelf for the process | tops out at about 2.8M tickets/s whatever the thread count; tight loop 44–50% below `GCHandle` at 2–4 pairs |
| GC pause, unbounded | up to 17.5% → 39% (4 producers) — mostly a fuller buffer: same msg/s with ~60% more records in flight |

### 16.2 Experiments, and why one shelf per producer

- **Smaller chunks** (8,192 spots, under the 85,000-byte large-object limit): no change in GC. Rejected.
- **One shelf per producer**, contention benchmark (million tickets/s, tight loop; with 1 µs of work per ticket in
  brackets): 2 producers 10.1 against `GCHandle` 8.9; 4: 18.7 against 5.7; 8: 24.0 (5.45) against 3.1 (2.63); 16:
  23.0 against 2.5. `GCHandle` has a process-wide limit of its own. One producer sent to from many threads: `GCHandle`
  ahead by 36–40% in the tight loop, equal with 1 µs of work (the one I/O thread limits both).
- **Equal load** (every build at the same rate, below its limit): CPU per message −2.5% to −18% for the per-producer
  shelf (GC work included); p50 and p99 the same; GC pause within noise with several producers, **+0.5 points with one
  producer** (1 producer × 4 threads, 12 passes: 4.2% → 4.8%; cause not found). RSS with one producer: no change
  beyond the spread of the runs (−5 to +5 MiB).
- **Spots holding a `GCHandle` made once and retargeted** (so the GC sees handles, as in Stage 5): the same GC pause
  as the shelf, and less of the CPU gain (+3.5% CPU with one thread). Rejected.

### 16.3 The change (D4), and the rule that decides

```
 create a producer:  shelf = new DeliveryShelf()
                     its one sync callback handle gets self = GCHandle to that shelf   (one per producer)
 send:               the state's producer's shelf .Put(state) → ticket
 callback:           self → this producer's shelf → .Find(ticket) → the state
 done:               that shelf .Remove(ticket)
 producer destroyed: after the native destroy returned (no callback can come), free the self GCHandle
```

- `DeliveryShelf.Shared` goes; a producer's shelf is made with it and reached from its `DeliveryReporter` (the
  state's side) and the sync callback's `self` (the core's side). The mocks keep their per-record `GCHandle`. Every
  producer makes its shelf, a mock included: a mock never puts on it, but a pre-existing test
  (`ProducerSyncDeliveryCallbackTests.Chain`) takes tickets through a mock's reporter. Only a real producer's shelf
  has the `self` handle.
- The `self` handle is freed where the sync callback handle is destroyed today (`NP:1508`, after the destroy), and on
  the constructor's failure path. Freed too early, a late callback would find no shelf; never freed, each shelf leaks.
  A test checks that a closed producer's shelf is collected, and that one collected without a close is too.
- The broker test's check 5 reads the producer's own shelf: `CountInUse()` is exactly 0 after `Close`.
- **The cloud rule:** the stage stays if, in one cloud run at the final tip, the 1 KiB sync Rust arm against the same
  run's sync librdkafka arm is at least 4 points better than Stage 5's −4.2% (Semaphore `d3d95244`). Otherwise the
  stage is dropped and the `GCHandle` kept. A result within 1 point of the line gets one repeat run.

## 17. Not verified

- The plan was first written from the code at `87a9d5426`, before anything was built; §16 records what was then measured.
- §9's −6% came from the scratch prototype (`DeliverySlots`, static, spot number only, a fixed limit of 4.2 million
  spots); §16 then measured this code, and D4's shelf per producer with the turn check (§16.2).
- The diagram in §5 writes `DeliveryShelf.Put` for short; the code calls the producer's shelf (`_reporter.Shelf.Put`).
- The cloud gain of the shelf alone is an expectation (§9); only shelf plus option A was run in the cloud, once.
- The final measurement of the D4 code, and the cloud run that decides (§16.3), come after the review.
