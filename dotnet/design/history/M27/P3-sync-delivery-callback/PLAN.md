# M27 Stage 3 — the .NET producers deliver through the core's synchronous callback

Status: agreed 2026-12-26 (production change). Actor and Critic number: N=140. Decisions: option B of §4; the test
edits of §8, option A; the rule and public-doc texts of §7 drafted by the Actor in the last stage, after the local
performance runs, and committed once you approve their wording. Amended 2026-12-26, after the Actor's first run: defect 6
(§6) and the handling of the sync tests that can no longer reach a callback on the core's thread without a broker (§8).

Branch `dev_prashah_m27_dotnet_perf`, on top of Stage 2 (`108dd0291`). References: `e9fba170d` (sync
`KafkaProducer`) and `fb2ec7ab4` (`AsyncKafkaProducer`) on `dev_prashah_dotnet_sync_callback_experiment`. They apply to
this base unchanged (`dotnet/src` and `rust/src` equal their parent's; `git cherry-pick -n e9fba170d fb2ec7ab4` on
`108dd0291` exits 0), but this plan re-derives the change: it fixes five defects they have (§6) and replaces their
handling of `IAsyncCallback` (§4).

Abbreviations: `NP` = `dotnet/src/Confluent.Kafka/Internal/NativeProducer.cs`, `NPT` = `…/NativeProducer.Transactions.cs`,
`DS` = `…/Internal/DeliveryState.cs`, `DR` = `…/Internal/DeliveryReporter.cs`, `CT` = `…/Internal/CompletionThread.cs`,
`FF` = `…/Internal/FutureFailure.cs`, `PSM` = `…/Internal/Interop/ProducerSendMarshal.cs`, `NM` =
`…/Internal/Interop/NativeMethods.cs`, `BH` = `rust/target/include/confluent_kafka_bindings.h` (generated from this base),
`cb.rs` = `rust/src/ffi/producer/callback.rs`, `mod.rs` = `rust/src/ffi/producer/mod.rs`, `CL` = `dotnet/CLAUDE.md`,
`FM` = `dotnet/.claude/rules/ffi-marshalling.md`.

## 1. In one paragraph

Today every record gets its own callback handle, and the core puts the record's completion on a queue. A .NET thread
(the producer's "completion thread", called the pump on the async producer) wakes up, drains the queue, runs the user's
callback, completes the future and reports back to the core. The core also offers a synchronous callback: one handle for
the whole producer, which the core calls directly where the record completes, with no queue and no report. This stage
moves both real producers to that handle, for every send. A callback runs right there, on the core's thread, unless an
`IAsyncCallback` is running or waiting on the async producer; then it waits behind it on the pump, as today (§4).

## 2. Today's path and the new path

```
TODAY (one record, any real producer send)

 caller thread                     core I/O task ("kafka-producer-ffi")        .NET completion thread / pump
 ─────────────                     ────────────────────────────────────        ─────────────────────────────
 build record (10 C calls)
 Callback_new_async  ── handle ──►
 send_with_callback ─────────────► batch is acknowledged
                                   push DeliveryJob on the queue (cb.rs:334-351)
                                   queue empty→non-empty: notify hook ───────► Signal(), wake (CT:167-198)
                                                                               __execute_callbacks (NP:714-753)
                                                                                 on_completion → DS.OnCompletion
                                                                                 read metadata (6 C calls)
                                                                                 DR.Deliver → the chain
                                                                                 user callback
                                                                                 complete the future
                                                                                 __set_callback_result (1 C call)

NEW (same record; the chain is idle, the usual case)

 caller thread                     core I/O task ("kafka-producer-ffi")
 ─────────────                     ────────────────────────────────────
 build record (10 C calls)
 ProducerRecord__set_opaque(ticket)   (replaces Callback_new_async)
 send_with_callback(shared handle) ► batch is acknowledged
                                   OnSyncCompletion called right here (cb.rs:415-450)
                                     RecordMetadata__opaque → ticket → DeliveryState
                                     read metadata (6 C calls)
                                     chain idle → user callback here
                                     complete the future, free the ticket
                                   (no queue, no notify, no drain, no report)
```

C calls per record (from the code): send side 14 before and 14 after (`set_opaque` replaces `Callback_new_async`,
PSM:62-76); completion side 7 before (6 metadata getters + `__set_callback_result`, DR:90-110) and 7 after
(`RecordMetadata__opaque` + 6 getters). What goes away per record is the queue push, the notify hook, the
`__execute_callbacks` drain and the thread hop (CT:249-266). One handle is made per producer
(`kafka_producer_Callback_new_err`, BH:57919) and destroyed after the producer's destroy.

The C API, from the header:

- `kafka_producer_Callback_new_err(void *self_, on_completion_fn_t on_completion, kafka_common_Error_t **out_err)`
  (BH:57919-57921): "one handle serves every record, each telling its own context through
  `kafka_producer_ProducerRecord__set_opaque_err` and `kafka_producer_RecordMetadata__opaque_err`"; it "may be destroyed
  while records sent with it are in flight, as they keep `self_` and `on_completion`" (BH:57905-57913).
- The function type: `void (*)(void *self_, const RecordMetadata_t *metadata, const Error_t *error,
  kafka_common_Error_t **out_err)` (BH:4241-4244). `metadata` and `error` are borrowed for the call (BH:4209-4210).
- The record's opaque is carried to the metadata on success, failure and refusal (cb.rs:425-430).
- Called exactly once per record the core accepted (mod.rs:2608-2612); never once the producer is destroyed (BH:72-75).
- `flush`, `commit_transaction`, `abort_transaction` and `close` "return only after it returned for every record they
  cover" (BH:4230-4232).

## 3. Which thread runs the user's callback

| Case | Before | After |
|---|---|---|
| `ICallback` or no callback, record acknowledged or failed by the broker | completion thread: `confluent-kafka-producer-completion` (NP:39) or `confluent-kafka-producer-pump` (NP:41) | the core's I/O task, a native thread (`kafka-producer-ffi`, mod.rs:1166); .NET sees `Thread.CurrentThread.Name == null` there |
| the same, on `AsyncKafkaProducer`, while an `IAsyncCallback` runs or completions wait behind one | pump | pump, behind it, in completion order (§4) — unchanged |
| `IAsyncCallback` | pump | pump — unchanged |
| Record refused inside a blocking `Send` (metadata timeout, too large, buffer full) | completion thread, after `Send` returned (CL:1504-1513) | inside `Send`, on the caller's thread, before it returns (BH:4225-4227), as Java's `doSend` (`KafkaProducer.java:1135`) |
| Record refused inside `AsyncKafkaProducer.Send` | pump | inside the call (inline try) or on the core's submission task (queued) (cb.rs:39-42) |
| `MockProducer`, `AsyncMockProducer` | completion thread / pump | unchanged (they keep the queued path) |

Java documents the same consequence: callbacks "will generally execute in the I/O thread of the producer and so should
be reasonably fast or they will delay the sending of messages from other threads" (`KafkaProducer.java:1022-1025` at the
`kafka` submodule's commit `1156b2752`). The header says the same of the core: "while it runs, the producer sends and
completes nothing else" (BH:4228-4229).

## 4. `IAsyncCallback` and completion order (option B)

### 4.1 What must hold

`IAsyncCallback` exists only on `AsyncKafkaProducer`; its `OnCompletion` returns a `Task` that the pump does not wait
for. The rules:

- **R1** — "While its `Task` runs, every later completion of the producer waits behind it, in completion order, whatever
  callback its send has (async, sync or none)" (CL:1539-1541).
- **R2** — each record's callback runs before its future completes (CL:840, decision 36).
- **R3** — "`Close` waits for the report; `Flush` and a transaction commit or abort wait for it when they succeed"
  (CL:1545-1546), and both wait for the callbacks of the records they cover.
- **R4** — a producer that never sends with an `IAsyncCallback` (every `KafkaProducer`, and most `AsyncKafkaProducer`s)
  gets the direct path on every record.

### 4.2 How today's code keeps R1 and R3

- Every completion reaches .NET through the core's queue, first in, first out (`push_back`,
  `rust/src/ffi/callback_queue.rs:294`), and enters one chain, `DeliveryReporter.Deliver` (DR:50-63). While an async
  callback's `Task` is unfinished, `Run` returns true and later deliveries wait in `_waiting` (DR:162-175, DS:336-362).
  When the `Task` ends, the pump reports it, completes its future and resumes the chain (DS:308-316, 364-374).
- The core does not wait for the `Task`: `DeliveryJob::run` calls the C callback and returns (cb.rs:653-697).
- `Flush` and `Close` wait for the reports: `flush_cb` "fires once every record sent before it completed and every
  delivery callback of those records reported" (BH, `kafka_producer_Producer_flush_cb`); `close_cb` likewise
  (mod.rs:3438-3442). A record waiting in the chain has not reported, so they wait for it too.

### 4.3 Why every send moves to the synchronous handle, `IAsyncCallback` included

With the synchronous handle the core counts a record as done when the function returns. So a record waiting in the
.NET chain is invisible to the core's `Flush` and `Close`, and .NET must wait for it itself (§4.6, §4.7).

If `IAsyncCallback` sends kept the queued handle, completion order would break: the core pushes the async record's job on
its queue, but .NET only sees it when the pump drains, later. A record completing in between, through the synchronous
handle, would find the chain idle and run first:

```
queued IAsyncCallback (rejected)                    synchronous handle for every send (chosen)
────────────────────────────────                    ──────────────────────────────────────────
t1 I/O task: B (async) done → job pushed on queue   t1 I/O task: B (async) done → handed to the chain,
t2 I/O task: A (sync) done → chain idle → A runs       chain marked running, B posted to the pump
   now, on the I/O task                ✗ A before B  t2 I/O task: A (sync) done → chain running → A waits
t3 pump: drains B, starts Task_B                    t3 pump: starts B's callback (Task_B)
                                                    t4 Task_B ends → B completes → A runs on the pump ✓
```

Both kinds of completion are then seen by .NET on the I/O task, in the order the core completes them, and the chain's
lock orders them. The reference's switch (`_asyncCallbackSeen`, from the first `IAsyncCallback` send every later send
takes the queue) is dropped: it let a record sent before the switch run while a `Task` was running.

### 4.4 The flow of one completion

```
OnSyncCompletion(self, metadata, error, ref outErr)          (core's thread: I/O task, submission task, or inside Send)
  │
  ├─ ticket = RecordMetadata__opaque(metadata) → DeliveryState
  ├─ copy the outcome: RecordMetadata (6 getters) and the failure   (borrowed for the call: copied in every case)
  │
  └─ DeliveryReporter.RunNowOrHand(state)
        │
        ├─ no IAsyncCallback ever sent on this producer (volatile flag)          ── run now  (no lock: R4)
        │
        └─ lock (_chainGate)
              ├─ ICallback/none and the chain idle (!_running)                   ── run now
              ├─ the chain running (an async Task, or completions waiting)       ── enqueue in _waiting  → later, pump
              └─ IAsyncCallback and the chain idle: mark it running, post to the pump → pump starts it

run now:                                     handed to the chain (pump):
  user ICallback (marker: in a callback        Run(queued: true): user callback, or start the IAsyncCallback
  of this producer, unless inside this          ... the Task ends → its end posted to the pump
  thread's own Send)                           complete the future, free the ticket
  complete the future, free the ticket         finished count + 1, wake any Flush/Close waiting for it
  a throw → out_err (core logs it, or the      a throw or a faulted Task → traced once (no report: the core's
  Send fails with it)                            call already returned)
```

`_running` is false only when `_waiting` is empty (DR:176-187), so "idle" needs one test.

### 4.5 The code (sketch)

`DeliveryReporter` (the chain) gains a hand-over and two counters:

```csharp
// Set by the producer before the first send with an IAsyncCallback, never reset. That send happens before its record
// can complete, so while it is false no completion can find the chain busy, and the core's thread takes no lock.
private volatile bool _asyncCallbackSent;
private long _handed;     // completions handed to the chain, under _chainGate
private long _finished;   // of those, the ones whose callback ended and future completed, under _chainGate
private readonly List<(long Target, TaskCompletionSource<bool> Done)> _finishWaiters = new();

internal void AsyncCallbackSent() => _asyncCallbackSent = true;

// On the thread the core completes the record on. True: the caller runs it now. False: it was handed to the chain,
// behind what runs or waits there, and the pump runs it.
internal bool RunNowOrHand(DeliveryState state)
{
    if (!state.HasAsyncCallback && !_asyncCallbackSent)
    {
        return true;
    }

    lock (_chainGate)
    {
        if (!state.HasAsyncCallback && !_running)
        {
            return true;
        }

        _handed++;
        if (_running)
        {
            _waiting.Enqueue(state);
            return false;
        }

        _running = true;
    }

    _completion.Post(() => RunChain(state, queued: true));
    return false;
}

// Each item of the chain, once its callback ended and its future completed (RunChain after Run returned false; the
// async end in OnAsyncCallbackEnded before Resume).
private void ItemFinished()
{
    List<TaskCompletionSource<bool>>? ready = null;
    lock (_chainGate)
    {
        _finished++;
        for (int i = _finishWaiters.Count - 1; i >= 0; i--)
        {
            if (_finishWaiters[i].Target <= _finished)
            {
                (ready ??= new List<TaskCompletionSource<bool>>()).Add(_finishWaiters[i].Done);
                _finishWaiters.RemoveAt(i);
            }
        }
    }

    if (ready is not null)
    {
        foreach (TaskCompletionSource<bool> done in ready)
        {
            done.TrySetResult(true);
        }
    }
}

// Ends once every completion handed to the chain so far has finished. Read after the core completed a flush, a commit,
// an abort or a close: every record those cover had its synchronous callback return before that (BH:4230-4232), so it
// either ran or was handed by then. The target is fixed here, so a steady stream of new completions cannot keep it
// from ending.
internal Task WhenHandedFinished()
{
    lock (_chainGate)
    {
        long target = _handed;
        if (_finished >= target)
        {
            return Task.CompletedTask;
        }

        TaskCompletionSource<bool> done = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _finishWaiters.Add((target, done));
        return done.Task;
    }
}
```

`DeliveryState`, the synchronous arrival:

```csharp
private void ArriveSync(IntPtr metadata, IntPtr error, ref IntPtr outErr)
{
    _failure = FailureOf(error);
    _delivered = CopyOutOrPlaceholder(metadata);   // borrowed for the call: copied before deciding
    if (!_reporter.RunNowOrHand(this))
    {
        return;                                    // the chain runs it on the pump; nothing in out_err
    }

    IntPtr report = IntPtr.Zero;
    using (SyncCallbackScope.Enter(_reporter, insideOwnSend: IsBeingSentHere()))   // §6 defect 3
    {
        if (_callback is not null)
        {
            try
            {
                _callback.OnCompletion(_delivered, _failure);
            }
            catch (Exception thrown)
            {
                report = ReportOf(thrown, CallbackThrew);   // traced once, as today
            }
        }
    }

    try
    {
        CompleteFuture();                          // R2: after the callback
    }
    finally
    {
        outErr = report;                           // the core logs it, or the Send fails with it (BH:4211-4220)
        Release();
    }
}

// A record that came through the synchronous handle has no callback_id and nothing to report to.
private void Finish(IntPtr report)
{
    if (_viaSyncHandle)
    {
        FreeError(report);                          // already traced once by ReportOf
    }
    else
    {
        _reporter.Report(_callbackId, report);
    }

    Release();
}
```

`NativeProducer`, the send (the flag is set before the record can complete):

```csharp
if (asyncCallback is not null)
{
    _reporter.AsyncCallbackSent();
}

if (!state.Send(_handle, in record, _syncCallback, ref outErr)) { /* as today */ }
```

### 4.6 `Flush`, commit and abort

Each first waits for the core's operation, as today, then for the chain up to the target read at that moment:

```
Flush():
  core flush_cb completed (every record sent before it: synchronous callback returned)   ← today's wait, unchanged
  await _reporter.WhenHandedFinished()          ← new: what those records handed to the chain has finished
```

```csharp
// NP:267-268 today: _failureCallbacks.After(FlushNativeWithCallback(cancellationToken), cancellationToken)
internal Task FlushWithCallback(CancellationToken cancellationToken = default) =>
    _failureCallbacks.After(ThenTheChain(FlushNativeWithCallback(cancellationToken), "flush", cancellationToken),
        cancellationToken);

private async Task ThenTheChain(Task coreOperation, string operation, CancellationToken cancellationToken)
{
    await coreOperation.ConfigureAwait(false);                      // throws as today when it failed
    // bounded as the core wait is (AwaitVoid, NP:1023): max.block.ms inside a callback, else without a bound
    await AwaitBounded(_reporter.WhenHandedFinished(), ReportWaitTimeout, CallbackWaitFormat, operation,
        cancellationToken).ConfigureAwait(false);
}
```

The same `ThenTheChain` wraps `CommitTransactionWithCallback` / `AbortTransactionWithCallback` (NPT:135-156), and the
blocking `Flush`, `CommitTransaction` and `AbortTransaction` (NP:420-450, NPT:76-87) wait on the task after their core
wait. Only after success, as today ("wait for it when they succeed", CL:1546). This is the pattern `Flush` already uses
for the async callbacks of serializer failures, which the core cannot see either (`FutureFailure.PendingCallbacks`,
FF; `_failureCallbacks.After`, NP:268, NPT:135-136).

From inside a callback nothing changes: `Flush` throws Java's "may lead to deadlock" message before any wait (NP:281-289,
437-440). A commit or abort from inside an `IAsyncCallback` after an `await` waits for a target that includes its own
callback, so the wait is bounded by `ReportWaitTimeout` (`max.block.ms` in an async callback, NP:958-959) and ends with
today's `TimeoutException` message (NP:54-58, 966-1006), as today (CL:1548-1549).

### 4.7 `Close`

```
Close() / Dispose() (a user thread):                      Close from a callback:
  core close_cb completed (Sender joined: every              close_with_timeout_cb(0) → close_cb (as today, NP:1220-1256)
    synchronous callback returned)                            close_cb completed (on the pump)
  wait _reporter.WhenHandedFinished()  ← new                  _reporter.WhenHandedFinished().ContinueWith(
  TearDown(): stop and join the pump (as today)                   → RequestTeardown(TearDown))           ← new
```

- `CloseAndTearDown` / `CloseAndTearDownAsync` (NP:1258-1291) wait for the chain between the core's close and
  `TearDown`, without a bound, as "`Close` waits for the report" today (CL:1545). The chain must finish before the pump
  stops: an async callback's end is posted to the pump (DS:308-316), and `TearDown` stops it (`_completion.Dispose()`,
  NP:1306-1326).
- From a callback (the I/O task, the pump, or an async callback after an `await`), `Close` still returns at once
  (NP:1220-1235). The teardown is requested when the chain has finished, by a continuation, never by blocking the pump:
  a close called from inside an `IAsyncCallback` is in the chain itself, and its own end must run on the pump first.

### 4.8 Examples

```
(a) The reference's gap, now kept                     (b) Flush with a running async callback
t0 Send A (ICallback)                                 t0 Send B (IAsyncCallback); B done → Task_B runs (2 s)
t1 Send B (IAsyncCallback) → flag set                 t1 Send A (ICallback); A done → waits behind Task_B
t2 B done → handed, chain running, Task_B starts      t2 Flush(): core flush completes at once (both callbacks
t3 A done → chain running → A waits                       returned from the core's view) → target = 2
t4 Task_B ends → B completes → A runs, on the pump    t3 Task_B ends → B, then A finish → finished = 2 → Flush returns

(c) Close called inside B's IAsyncCallback, after an await
t0 B's Task: await …; producer.Close()  → close_with_timeout_cb(0), returns at once
t1 close_cb completes on the pump → teardown waits for the chain (B is in it)
t2 B's Task ends → its end runs on the pump → finished → teardown runs → pump stops
```

### 4.9 What this costs

- `KafkaProducer`, and an `AsyncKafkaProducer` that never sends with an `IAsyncCallback`: one volatile read per
  completion, no lock (R4).
- After the first `IAsyncCallback` send: one uncontended lock per completion; a record that has to wait is handled on the
  pump, as today.
- `Flush`, commit, abort and `Close`: one lock and, when nothing is pending, an already-completed task.

## 5. Exceptions, Close, and calls from inside a callback

- **A throwing `ICallback` that runs now.** Caught, traced once (decision 20), stored in `*out_err` (BH:4211-4220). On
  the I/O task the core logs it and the future keeps the record's outcome. For a record refused inside `Send`, the
  exception leaves `Send` (sync) or faults the first stage (async), as Java's `doSend` lets it propagate. The future is
  completed first.
- **A throwing callback, or a faulted `Task`, that ran in the chain.** Traced once; the future keeps the record's outcome.
  The core's own log line ("Error executing user-provided callback …", cb.rs:479-505) is not written: its call already
  returned.
- **Close.** §4.7. One contract change: a `Close` whose token fires while a refused record's callback runs on the core's
  submission task no longer waits for that callback (found by `PublicSerializerDisposalTests`, §8). A `Close` from a
  callback that runs inside this thread's own `Send` (a refused record) closes as Java's `close()` does there and leaves
  the teardown until that `Send` returns (§6 defect 6).
- **Calls from inside a callback** ("in a callback" = in a synchronous callback of this producer on the I/O task, on the
  pump, or in an `IAsyncCallback`):
  - `Flush` throws Java's "KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to
    deadlock." (NP:51-52); `Close` closes as for a zero timeout (NP:1220-1256); `PartitionsFor` and the five transaction
    calls end after `max.block.ms` with Kafka's `TimeoutException` (CL:1673-1676, FM:1111-1116) — kept, once §6 defect 2
    is fixed.
  - A blocking `Send` from a callback on the I/O task that needs metadata or buffer memory waits out `max.block.ms`, since
    the I/O task is the one waiting (BH:4234-4237), as in Java.
  - A record refused inside `Send` runs its callback on the caller's thread, which is not "in a callback" (cb.rs:377-385;
    Java runs it inside `doSend`).

## 6. Defects of the reference commits (fixed here)

Found by running the unit tests with the two commits applied (§8) and by reading the code:

1. **ABI convention.** The delegate declares `IntPtr outErr`; the header's `kafka_common_Error_t **` is `ref IntPtr` in
   this binding. `NativeAbiConformanceTests.EveryDllImport_MatchesTheGeneratedHeader` fails: "parameter 3 'outErr' (C
   'out_err'): C 'kafka_common_Error_t **' vs C# 'IntPtr': expected ref IntPtr". Fix: `ref IntPtr outErr`; it "points at
   `NULL` on entry" (BH:4212), so it is valid.
2. **Unbounded waits from a synchronous callback.** `InCallback` was widened, but `WaitTimeout`, `ReportWaitTimeout` and
   `CallbackWaitFormat` were not (NP:955-964): from a synchronous callback on the I/O task they give
   `Timeout.InfiniteTimeSpan`, so `PartitionsFor` and the transaction calls hang (16 test cases hit the tests' 30 s
   guard). Fix: the three use the same "in a callback of this producer" check as `InCallback`.
3. **The detector.** `[ThreadStatic] bool s_inSyncCallback` is per thread, not per producer (inside producer A's callback,
   producer B's `Flush` would throw; today's check is per producer, NP:953), and it is set for a record refused inside
   this thread's own `Send`, which the core and Java do not count as a callback (cb.rs:377-385). Fix: the thread-static
   holds the `DeliveryReporter` whose callback runs, compared by reference; `ProducerSendMarshal` marks the state it is
   sending in another thread-static around the native send, and `ArriveSync` does not enter the scope for that state.
4. **A throwing callback during an inline refusal leaves its state kept until destroy.** `ArriveSync` releases the state,
   then `Send` sees the error and calls `KeepAfterFailure`, which finds `_producer` null and keeps it (DS:133-153,
   NP:389-394), where nothing removes it. Fix: `KeepAfterFailure` does nothing for a released state.
5. **Constructor order.** The handle is made after the completion thread started (NP:99-101 + `e9fba170d`); a failing
   `Callback_new_err` would leave the thread running. Fix: make the handle first.
6. **`Close` from a callback inside this thread's own `Send` deadlocks** (found by the Actor's first run, 2026-12-26). A
   record the core refuses inside a blocking `Send` (or the async `Send`'s inline try) runs its callback inside that call,
   on the caller's thread, and that is not "in a callback" (cb.rs:377-385; defect 3). A `Close` (or `Dispose`) there takes
   the ordinary path, whose `TearDown` waits until no call is in flight (`WaitForTheCompletions`, `_uses.WaitForNone`,
   NP:1313-1321). The outer `Send` is one, and it waits for the callback, which waits for `Close`: a circle. Today it
   cannot happen, because that callback is queued and runs after `Send` returned. Java's `close()` there works.

   ```
   Send(record)                (calls running = 1)
     └─ callback (inside Send)
          └─ Close(): close ✓ → stop the completion thread ✓ → wait for calls running = 0 ✗ (Send is one)
   ```

   Fix: such a `Close` refuses new calls and closes the core producer as Java's `close()` does there (its own timeout; no
   zero-timeout override and no warning, as this is not the I/O thread), then hands the teardown to the completion thread
   with `RequestTeardown(TearDown)` and returns. That thread's last loop already waits until no call is in flight
   (CT:268-290), so the teardown (free the native producer, dispose the serializers) runs right after the outer `Send`
   returns. This is the path a `Close` from a callback already takes (NP:1220-1256); the core refuses a destroy inside a
   call anyway. Visible difference: that `Close` returns before the teardown has finished; from then on every call throws
   the closed producer's `IllegalStateException`, as usual. The "inside this thread's own `Send`" test reuses defect 3's
   thread-static (the state being sent).

## 7. Rules and public docs this change departs from

This is a production change, so the rules and the public docs must describe the new behaviour. The root `CLAUDE.md` says
agents must not change it themselves ("Any change to this prompt is to be avoided by automatic agents. Suggestions for
changes are possible through the process highlighted in agent-roles.md"); the binding's rule files are edited only with
your approval. Decided (2026-12-26): the Actor drafts the new texts in the last stage, after the local performance
runs; you approve the wording; then they are committed. Not in this stage.

What the new texts must change (quoted today):

- CL:1479-1480: "Since M19/P1 it crosses the ABI as one `Callback_t` per record (ffi §A6, decision 10)."
- CL:1482-1486: "**Thread.** It runs on the producer's completion thread (`confluent-kafka-producer-completion` or
  `confluent-kafka-producer-pump`) … So one producer's callbacks never overlap each other."
- CL:1504-1513: the refused record's callback runs "through the callback queue, on the completion thread … *(recorded
  deviation … Goes when: the core runs the callback of a record it refuses inside the send call)*" — the condition is
  met: the deviation goes.
- CL:1531-1534: "**Throwing.** An exception the callback throws is reported to the core through `local_callback` …"
- CL:1539-1546 (the async form): kept in substance; how it is done changes (§4).
- CL:840, CL:298, CL:328: the callback "fires on the producer's completion thread".
- FM:225-229 (§0.3): "… No callback fires on a native thread of its own; the binding chooses the thread that drains."
- FM:318-322, 327-328, 386-389 (§A1): every delivery callback runs on the `CompletionThread`, "never on a native thread
  of the core's".
- FM:466-469, 491 (§A2): the per-send `Callback_t` "which the send consumes on every path".
- FM:878-883, 898-903, 944-959, 963-966, 973-977, 993-995, 1005-1006 (§A6): one `Callback_t` per record, reported
  through `Producer__set_callback_result`; "one `Callback_t` for several records" listed as an anti-pattern.
- FM:1072-1079 (§A7): the in-callback detector (a third one is added).
- Root `CLAUDE.md:144` (§4 C FFI Conventions): "callbacks fired by Rust background tasks (delivery callbacks) are always
  queued" — needs the agent-roles proposal process; the core itself already offers the synchronous form (cb.rs:30-45).
- Public XML docs: `dotnet/src/Confluent.Kafka/Producer/ICallback.cs:28-31` ("It runs on the producer's completion
  thread …"), `:47-52` (a refused record fires "later, on the completion thread"), `:64-70`; the matching text in
  `IAsyncCallback.cs`, `IProducer.cs`, `IAsyncProducer.cs` where it says the same.

## 8. Tests

**Baseline.** On `108dd0291`, `dotnet test -f net10.0 Confluent.Kafka.UnitTests` fails 439 of 10318, every one with
"The Kafka sources are not at …" (the `kafka` git submodule is not checked out here). With the two reference commits
applied, 45 more fail:

| Group | Tests (cases) | Why it fails | Handling |
|---|---|---|---|
| ABI | `NativeAbiConformanceTests.EveryDllImport_MatchesTheGeneratedHeader` (1) | §6 defect 1 | fix the code; test unchanged |
| P/Invoke count | `NativeMethodsPrelinkTests.TheSweepFindsEveryDllImport` (1) | expects 1027 `DllImport`s, now 1031 | update the expected count |
| In-callback waits | `PublicProducerInCallbackTests.PartitionsFor_FromADeliveryCallback_…` (6), `PublicProducerTransactionTests.TransactionCall_FromASyncDeliveryCallback_EndsAfterMaxBlockMs` (10) | §6 defect 2 (hang), then the callback-thread name | **async** cases: fix the code; update the thread-name assertions. **sync** cases: see the next paragraph |
| Callback thread name | `PublicProducerInCallbackTests` Close/Flush (8), `PublicProducerSendWithCallbackTests` `Send_WaitingForMetadata_…` (2) and `SyncSend_FromADeliveryCallback_…` (2), `PublicProducerFirstStageTests` (1), `PublicSyncProducerKafkaFutureTests` (1) | assert `confluent-kafka-producer-completion` / `-pump`; now `null` (I/O task) or the caller's thread | update to the new thread (the sync in-callback cases: next paragraph) |
| Held completion thread | `PublicProducerUnfinishedSendTests` (5) | hold the completion thread to keep a send unfinished; it no longer gates completion | see the next paragraph |
| Refusal runs inside `Send` | `PublicProducerSendWithCallbackTests.Callback_RunsBeforeTheFutureCompletes` (1), `AThrowingCallback_IsTracedOnce_…` (2) | the callback now runs inside `Send`; a throw now leaves `Send` | update to Java's contract |
| Close and a callback on the submission task | `PublicSerializerDisposalTests.…ATokenThatFiresDuringClose` (1) | the contract change in §5 | update to the new contract |

These counts are for the reference commits; option B changes the `IAsyncCallback` path, so the Actor reruns the whole
suite after implementing and reports every failure with its reason before editing any test. The tests of the async
callback chain (R1–R3) are expected to pass unchanged.

**Decided (2026-12-26): option A.** The edits in the table are approved, each test checking what it checks today against
the new contract. A test that fails for a reason not in the table is reported, not edited.

**Amended 2026-12-26 (approved): the sync tests that cannot reach a callback on the core's thread without a broker.** A unit
test has no broker, so the only way it makes a sync `KafkaProducer` fire a callback is a record refused inside `Send` (an
unreachable broker), whose callback now runs inside `Send` and is not "in a callback" (defect 3). So:

- `PublicProducerInCallbackTests` (Flush, Close, PartitionsFor) and
  `PublicProducerTransactionTests.TransactionCall_FromASyncDeliveryCallback_EndsAfterMaxBlockMs`, **sync** cases: changed
  to check Java's contract for a callback run inside `Send`: `Flush` flushes normally, `PartitionsFor` and the transaction
  calls behave as ordinary calls, `Close` closes and the teardown runs after `Send` returns (defect 6). Their **async**
  cases keep checking the in-callback rules: the async producer's refused record runs its callback on the core's
  submission task, which counts as a callback.
- The sync `KafkaProducer`'s in-callback rules from a callback on the core's thread (`Flush` throws Java's message,
  `PartitionsFor` and the transaction calls end after `max.block.ms` with Kafka's `TimeoutException`, `Close` closes as for
  a zero timeout): new broker-backed tests in `Confluent.Kafka.IntegrationTests` (they skip without Docker).
- `PublicProducerUnfinishedSendTests`, the 5 sync tests: the four that test the future itself (`Cancel`, `Get` with a zero
  timeout, `Get` with a token, the callback before the future) use `MockProducer(autoComplete: false)`, whose send stays
  unfinished until `CompleteNext` (the mock keeps the queued path; the async versions of these tests already use the mock).
  `ThenApply_OnASend_CompletesOnTheCompletionThread` changes to the new contract: on a real producer a refused send's
  `ThenApply` runs inside `Send`, on the caller's thread. The mock's own completion-thread test stays.
- `PublicSerializerDisposalTests`' sync close-from-a-callback case, if it uses the same vehicle: the same treatment as the
  sync in-callback cases (Java's contract inside `Send`, defect 6).

**New tests:**

- the ticket round trip, and a synchronous callback's thread is not the completion thread;
- §4: an `ICallback` record sent before the first `IAsyncCallback` send, completing while its `Task` runs, waits behind
  it (example a); mixed completions run in completion order; a waiting `ICallback` runs on the pump;
- §4.6: `Flush`, commit and abort wait for a running `Task` and the completions behind it (example b), and end under a
  steady stream of new async completions (the fixed target); a commit from inside an `IAsyncCallback` after an `await`
  ends after `max.block.ms` with the `TimeoutException`;
- §4.7: `Close` waits for the chain; `Close` from inside an `IAsyncCallback` returns at once and tears down after it ends
  (example c);
- §6: a call from a synchronous callback ends after `max.block.ms` (defect 2); producer B is not in a callback inside
  producer A's, and an inline refusal is not either (defect 3); a throwing callback during an inline refusal leaves no
  kept state (defect 4); a `Close` from a callback inside `Send` returns, the producer is closed, and the teardown runs once
  `Send` returned, on the sync and the async producer (defect 6);
- the broker-backed tests above.

**Other checks.** `dotnet format --verify-no-changes`; the net462 build (CL §7); `make -C dotnet perf-unit-test-dotnet`.

## 9. Files that change

| File | Change |
|---|---|
| `Internal/Interop/NativeMethods.cs` | `CallbackOnCompletionSync` (`ref IntPtr outErr`), `CallbackNewSync`, `CallbackDestroy`, `ProducerRecordSetOpaque`, `RecordMetadataOpaque` |
| `Internal/DeliveryState.cs` | `NewSyncCallback`, `DestroySyncCallback`, `Ticket`, `OnSyncCompletion`, `ArriveSync`, `_viaSyncHandle` in `Finish`, the per-producer scope, `KeepAfterFailure` ignores a released state |
| `Internal/DeliveryReporter.cs` | `AsyncCallbackSent`, `RunNowOrHand`, `_handed` / `_finished`, `ItemFinished`, `WhenHandedFinished` |
| `Internal/AsyncDeliveryState.cs` | `Send` passes the handle |
| `Internal/Interop/ProducerSendMarshal.cs` | the handle and the opaque instead of `Register()`; mark the state being sent |
| `Internal/NativeProducer.cs`, `NativeProducer.Transactions.cs` | the handle (made before the completion thread), the in-callback check and timeouts, the chain wait in `Flush` / commit / abort / `Close`, the teardown after the chain from a callback, destroy the handle in `AfterDestroy` |
| `dotnet/tests/Confluent.Kafka.UnitTests/…` | the edits of §8 (if approved) and the new tests |
| `dotnet/design/history/M27/P3-sync-delivery-callback/PLAN.md` | this plan |
| last stage, after your approval | `dotnet/CLAUDE.md`, `ffi-marshalling.md`, the public XML docs (§7) |

No Rust core or C header change.

## 10. What could break

- A user callback that blocks or is slow now stops the producer's sending, not only its other completions, as in Java.
- A `Get()` without a timeout on another record's future, from inside a callback, now blocks the I/O task, so `Close` and
  `Flush` wait for it too (today it blocks the completion thread, and `Close` waits as well).
- `KafkaFuture` actions (`ThenApply`, `WhenComplete`) run on the completing thread, now the I/O task for a record that
  runs now (`KafkaFutureImpl.cs:29`).
- Code that relied on `Send` returning before a refused record's callback runs, or on a callback's throw never leaving
  `Send`, sees Java's behaviour instead.
- A refused record's callback on the caller's thread can run at the same time as another record's callback on the I/O
  task, as in Java; acknowledged records' callbacks still never overlap.
- On `AsyncKafkaProducer`, a completion that finds the chain busy runs on the pump: the thread a given `ICallback` runs on
  depends on whether an `IAsyncCallback` is in progress.

## 11. How it is measured

The same local setup as Stages 1–2 (3 Kafka 4.4.0 brokers in Docker, PLAINTEXT; client container on the same network;
client on vCPUs 0–8, brokers on 9–17; 30 s warmup + 120 s; a fresh cluster and topic per run; the cloud driver's harness
environment, `SOCKET_BUFFER_BYTES` unset), built with `cargo xtask perf-cloud build --group dotnet`. The harness's async
arm uses `ICallback` (`dotnet/tests/Performance/PerfV3/V3Backends.cs:32`), so it takes the direct path.

A/B: **before** = `108dd0291` (the Stage 2 build), **after** = this stage's tip. Per value size: Rust sync and async
before, Rust sync and async after, librdkafka sync and async once (PerfV2 is the same code in both trees) = 6 runs per
size per pass, 100 B and 1 KiB, 3 passes with the order alternating = 36 runs (~2 h). Same set-aside rules. The report
shows per cell: mean msg/s, each run, p50 and p99, CPU, the after/before change for the Rust clients, and Rust against
librdkafka, next to the Stage 2 table.
