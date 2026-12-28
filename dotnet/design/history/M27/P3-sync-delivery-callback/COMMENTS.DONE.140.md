# COMMENTS.DONE.140 — M27/P3, fix round 1

## 140-1 — High — `908a0f707` — Close/Dispose from a record future's `WhenComplete`/`ThenApply` action hangs the producer

- **Where:** `dotnet/src/Confluent.Kafka/Internal/DeliveryState.cs:439-473` (`ArriveSync`). The marker is set at
  440-444 and restored at 460-463, before `CompleteFuture()` at 465-468. `dotnet/src/Confluent.Kafka/Internal/NativeProducer.cs:1009-1013`
  defines `OnCallbackThread` / `InCallback` / `InsideOwnSend`. `:1296-1310` is `CloseWithin`, which takes the ordinary
  path. `:1419-1437` is `CloseAndTearDown`, which blocks in `closed.Wait(Timeout.InfiniteTimeSpan)` at 1426. `Dispose`
  at `:608-638` takes the same path.
- **What is wrong:** on the direct path the record's future is completed on the core's thread (its I/O task), after
  `s_inSyncCallbackOf` has been restored. The future's `WhenComplete` actions and `ThenApply` dependants run inline
  there: `FutureState.cs:452-458`, `:504`; `KafkaFutureImpl.cs:29` says "run inline on the completing thread".
  - For the binding, a call from such an action is not "in a callback": `InCallback` is false. For the core it still is
    one, since the action runs inside the core's call of the synchronous callback.
  - So `Close()`, `Close(TimeSpan)` and `Dispose()` take the ordinary path. They block the core's I/O task waiting for a
    `close_cb` completion. The core does not deliver that completion while its I/O task is blocked.
  - The result is a permanent hang: the producer neither sends nor completes anything any more.
  - On the base the same action ran on the completion thread (`InCallback => _completion.IsCurrentThread || …`,
    `NativeProducer.cs@4a4e99ec5:953`), so `CloseFromCallback` returned at once.
  - Plan §10 (PLAN.md:596-597) notes that actions now run on the I/O task. It does not note that they lose the
    in-callback rules.
  - The conventions apply those rules to them. Root `CLAUDE.md:535` covers a call from a `then_apply` function or a
    `when_complete` action of a record future: `close()` closes as `close(timeout=0)` and returns at once. Java's
    `close()` likewise checks `Thread.currentThread() == ioThread`, and that is the thread these actions now run on.
- **Failure scenario:** `KafkaProducer` (or `AsyncKafkaProducer.Dispose()`) with a broker:
  `producer.Send(record).WhenComplete((md, ex) => producer.Close())`, for example "close on the first failure". When
  the record is acknowledged, `Close()` never returns and the producer is wedged. This happens with no concurrent
  operation; with a `Flush()` running on another thread, that `Flush()` hangs as well.
- **Evidence (broker experiment; warm-up send, then `linger.ms=200`, so the future is pending when the action is
  registered):**

  | Run | Action thread | `InCallback` (reflection) | Close returned | `_outstanding` |
  |---|---|---|---|---|
  | tip, Close alone | `null` (native) | False | no, within 20 s | 1 (the close's completion never ran) |
  | tip, Close plus a concurrent `Flush()` | `null` (native) | False | no | 2 (Flush did not return either) |
  | `4a4e99ec5`, both variants | `confluent-kafka-producer-completion` | True | yes | — |

  On the base, `Flush` also returned.
- **Other calls from such an action** also lose the binding's rules, though without hanging:
  - `Flush` is still refused, but by the core, with no `Trace` line from the binding.
  - `PartitionsFor` and the transaction calls get `Timeout.InfiniteTimeSpan` from the binding. They end only on the
    core's own `max.block.ms`, with the core's message, not the in-callback `TimeoutException` text.
- **Fix direction:** in `ArriveSync`, keep the per-producer marker set across `CompleteFuture()`, and restore it after
  the future's actions have run. Actions on the core's thread then count as "in a callback", as they did on the
  completion thread. The inline-refusal case (`s_sending == this`) is unchanged: there the marker is not set, and
  `InsideOwnSend` handles it.

- **Resolution:** **Resolved in `94279dd53` (code) and `2a878e823` (test).** `ArriveSync` keeps `s_inSyncCallbackOf` set across `CompleteFuture()` and restores it in the `finally`. So a record future's actions that run on the core's I/O task are in a callback: `Close`/`Dispose` take `CloseFromCallback`, and `Flush` throws Java's message. An inline refusal inside this thread's own `Send` still sets no marker. The new broker test `FlushAndClose_FromARecordFuturesActionOnTheProducersThread_FollowTheInCallbackRules` checks Flush's message, a prompt Close with the override trace, and a teardown afterwards (a disposable serializer disposed once, after the action). With the marker restored before `CompleteFuture()`, it fails after 68 s.

## 140-2 — Low — `908a0f707` — defect 6 misses an own `Send` lower on the stack (nesting through another producer)

- **Where:** `dotnet/src/Confluent.Kafka/Internal/DeliveryState.cs:148-150`: `SendingFor` reads only the innermost
  `s_sending`, which `Sending`/`Unsending` at `:139-146` replace. `NativeProducer.cs:1013` (`InsideOwnSend`),
  `:1302-1310`, and `TearDown` at `:1471-1481` (`_uses.WaitForNone()`).
- **What is wrong:** the "inside this thread's own Send" test looks only at the innermost send on the thread. It
  misses a `Send` of the same producer further down the stack:
  1. A's record is refused inside `A.Send`, and A's callback runs there.
  2. A's callback sends on producer B, whose record is also refused inside `B.Send`.
  3. B's callback calls `A.Close()`.
  4. `s_sending` now holds B's state, so `InsideOwnSend` is false for A. `InCallback` is false too, since neither
     refusal sets the marker.
  5. A therefore takes `CloseAndTearDown`. After the core close, `TearDown` waits in `_uses.WaitForNone()` for
     `A.Send`, which is on this very thread. This is the defect-6 circle, closed through another producer.
- **Failure scenario:** a dead-letter pattern. A's failure callback forwards the record to producer B, B also refuses
  it (metadata timeout, record too large), and B's callback closes A. `A.Close()` never returns and `A.Send` never
  returns.
- **Evidence (unit experiment, no broker, two `UnreachableProducers.Sync(300)`):**
  - Tip: B's callback runs, and `A.Close()` has not returned after 15 s.
  - `4a4e99ec5`: passes in about 1 s, because each callback ran on its producer's completion thread after its `Send`
    returned.
- **Fix direction:** answer "inside a send of this producer" for every send enclosing the call on this thread, not
  only the innermost. For example, keep the chain of the previous sending states that `Sending` returns, or a short
  per-thread list.

- **Resolution:** **Resolved in `94279dd53` (code) and `2a878e823` (test).** `SendingFor` walks a per-thread stack of the states being sent (`[ThreadStatic]` array plus depth), so a send of this producer anywhere below on the stack counts. A per-state link field was tried first and dropped: it grew `DeliveryState` by 8 B and broke the three send allocation-budget tests. The Critic's scenario is now the unit test `Close_FromAnotherProducersCallbackNestedInsideThisProducersSend_Closes_AndTearsDownOnceSendReturned`. With only the innermost send checked, it hangs (blame-hang abort).

## 140-3 — Low — `0afe78456` — the async defect-6 test does not check the teardown the plan requires

- **Where:** `dotnet/tests/Confluent.Kafka.IntegrationTests/ProducerInCallbackBrokerTests.cs:233-281`
  (`Close_FromACallbackInsideAsyncSend_ClosesTheProducer`).
- **What is wrong:** plan §8 (PLAN.md:569-570) requires, for defect 6, that the teardown runs once `Send` returned,
  "on the sync and the async producer". The async test checks only three things:
  - `Close().Wait()` completed;
  - the callback ran on the send thread;
  - a later `Send` throws the closed `IllegalStateException`.

  Neither the teardown nor its timing is observed. The `finally`'s `DisposeAsync()` returns at once on a closed
  producer (`TryBeginClose`, `NativeProducer.cs:652-655`), so it does not exercise the teardown either.
- **Failure scenario:** a regression in which `CloseInsideOwnSendAsync`'s `TearDownAfterTheChain()` never requests the
  teardown would pass this test. The serializers would then never be disposed and the pump never stopped.
- **Evidence and how to observe it:** the integration project has no `InternalsVisibleTo`, so `OnTornDown` is out of
  reach. The teardown is still visible through the public API: an `IAsyncDisposable` serializer given to `Create` is
  disposed at the teardown (`dotnet/CLAUDE.md` §4 **Close/Dispose**, step 6). The test can check that it is not
  disposed while inside `Send`, and is disposed exactly once afterwards. The sync counterpart
  (`ProducerSyncDeliveryCallbackTests.Close_FromACallbackInsideSyncSend_…`) does check it.

- **Resolution:** **Resolved in `2a878e823`.** `Close_FromACallbackInsideAsyncSend_ClosesTheProducer` now gives `Create` an `IAsyncDisposable` value serializer. It asserts 0 disposals inside the callback after `Close` completed, and exactly 1 after `Send` returned.

## 140-4 — Low — `908a0f707` — three edited "callback runs inside Send" assertions compare thread names

- **Where:**
  - `dotnet/tests/Confluent.Kafka.UnitTests/PublicSyncProducerKafkaFutureTests.cs:180,201`;
  - `PublicProducerSendWithCallbackTests.cs:262,270` (`Send_WaitingForMetadata_…`, sync);
  - `PublicProducerSendWithCallbackTests.cs:327,348-349` (the nested sync case).
- **What is wrong:** the three tests compare `Thread.CurrentThread.Name` of the `TestTimeout.Run` pool thread with the
  callback's thread name, which does not identify the thread on either framework:
  - **net462**, which the Windows CI legs run (`.semaphore/semaphore.yml:799-803`): a pool thread has a null name, as
    the core's native threads do. The assertions pass whether the callback ran inside `Send` or on the core's I/O or
    submission task.
  - **net10.0**: every pool thread is named `.NET TP Worker` (checked with a probe). The assertions prove only that the
    callback ran on some pool thread.

  The base assertions named the completion thread and failed on both frameworks for a wrong thread. The sibling edits
  (`Callback_RunsBeforeTheFutureCompletes`, `PublicProducerInCallbackTests.Run`, `ProducerSyncDeliveryCallbackTests`)
  compare `Environment.CurrentManagedThreadId`, which is what the plan's "the caller's thread" needs.
- **Failure scenario:** on net462, a regression that moved the sync refusal's callback back off the caller's thread
  passes these three tests. Only net10.0 catches it, and only when the new thread is a native one.

---

- **Resolution:** **Resolved in `94279dd53`.** The three assertions compare `Environment.CurrentManagedThreadId` of the sending thread with the callback's: `PublicSyncProducerKafkaFutureTests` uses `ThreadRecordingCallback.ThreadId`; `Send_WaitingForMetadata` uses a new `RecordingCallback.LastThreadId`; the nested sync send uses `NestedSendCallback.ThreadId`, which replaces its `ThreadName`.


---

## Docs round (uncommitted drafts of §7) — resolved

### 140-D1 — Fix before committing — FM §A7: the in-callback rules now hang off the "inside own `Send`" sentence

- **Where:** `ffi-marshalling.md:1155-1162`, the sentences inserted at the end of the intro of the
  **In-callback rules** bullet. The inserted text ends:

  > "There the calls are ordinary, except `Close` / `Dispose`: it closes the core producer with its own timeout and no
  > warning, then leaves the teardown to the `CompletionThread`, … (that teardown waits for the calls in flight, the
  > outer `Send` among them):"

  It is followed by the three sub-bullets "`Flush` throws at once …", "A queued wait waits at most `max.block.ms` …" and
  "`Close` from a callback overrides a non-zero timeout to 0 …".
- **Why it is wrong:** at HEAD, the colon that introduced the three in-callback rules ended the detector sentence
  ("… ledger 80, pick 4):"). Now it ends the inside-own-`Send` sentence. So the list reads as the rules for a callback
  inside `Send`, which is the opposite of what that sentence says. It is also the opposite of the code:
  - `Flush` there is an ordinary flush: no marker is set for that state (`DeliveryState.cs:466-471`), so `InCallback`
    is false (`NativeProducer.cs:1011`, `:460-463`).
  - Waits there are unbounded (`WaitTimeout`, `NativeProducer.cs:1015`).
  - `Close` keeps its timeout and writes no warning (`CloseInsideOwnSend`, `NativeProducer.cs:1385-1400`).
- **Fix:** end the detector sentence with "…; ledger 80, pick 4):" again. Move the inside-own-`Send` sentences after the
  three sub-bullets, as a paragraph or bullet of their own.

- **Resolution:** Fixed in the working tree (uncommitted): FM §A7's detector sentence ends "…ledger 80, pick 4)" again and introduces the three rules; the inside-own-`Send` case is its own bullet after them, saying none of the three applies.

---

### 140-D2 — Fix before committing — the in-callback remarks of `IProducer` / `IAsyncProducer` were left stale

- **Where:**
  - `IProducer.cs:81-83` (`InitTransactions`): "Called from inside a delivery callback, it waits at most
    `max.block.ms`, then throws a `TimeoutException`, because its completion is queued behind the callback that waits
    … The same holds for the other four transaction methods."
  - `IProducer.cs:108` (`BeginTransaction`): "called from inside a delivery callback it times out after
    `max.block.ms`".
  - `IProducer.cs:383-384` (`Close(TimeSpan)`): "Called from inside a delivery callback it does not block: it closes
    as for `TimeSpan.Zero`, and the producer is torn down after the callback returns."
  - `IAsyncProducer.cs:154-156` (`InitTransactions`, the same text, "…delivery callback's synchronous part").
  - `IAsyncProducer.cs:254-256` (`CommitTransaction`: "…because it waits for that callback's own report").
  - `IAsyncProducer.cs:281-283` (`AbortTransaction`, "as `CommitTransaction` does").
  - `IAsyncProducer.cs:442-443` (`Close(TimeSpan)`, the same text as `IProducer`'s).
- **Why it is wrong since Stage 3:**
  1. **The rules no longer hold for every delivery callback.** A callback run inside `Send` for a record refused
     there is a delivery callback, and there the calls are ordinary (`CLAUDE.md:1695-1696`, FM §A7, `ICallback.cs:75-77`).
     - Nothing is bounded by `max.block.ms`: when `OnCallbackThread` is false, `WaitTimeout` and `ReportWaitTimeout`
       are `Timeout.InfiniteTimeSpan` (`NativeProducer.cs:1009-1019`).
     - `Close(TimeSpan)` there takes `CloseInsideOwnSend(timeoutMs)`. It closes with its own timeout and blocks until
       the close completes (`NativeProducer.cs:1302-1305`, `:1385-1400`).
     - The sync rows of `PublicProducerTransactionTests.TransactionCall_FromASyncDeliveryCallback_EndsAfterMaxBlockMs`
       assert this. They expect the exception the call throws outside a callback, within `MaxBlockMs - 50`
       (`:587-590`).
     - On a `KafkaProducer` without a broker, this is the only delivery callback there is.
  2. **The reason given is no longer what happens on the real producers.**
     - A callback on the core's I/O task does not hold the completion thread, so a queued completion could still be
       drained there. What the call waits for needs the thread that the callback blocks; FM now says so
       (`ffi-marshalling.md:1196-1198`).
     - "Its own report": a real producer's synchronous callback reports nothing (FM:917-923). After an `await`, a commit
       waits for the delivery chain, which holds that callback's record (`ThenTheChain`, `WhenHandedFinished`).

  Plan §7 lists "the matching text in … `IProducer.cs`, `IAsyncProducer.cs` where it says the same". REVIEW §3's list
  of docs it left unchanged covers only `IProducer.cs:325` and `:363`.
- **Fix:** limit each remark to a callback on the producer's thread, and state the inside-`Send` case. For example:
  - `InitTransactions`: "Called from inside a delivery callback that runs on the producer's thread (its I/O thread or
    the pump), it waits at most `max.block.ms` and then throws …, because what it waits for needs the thread the
    callback blocks; … From a callback run inside `Send`, for a record refused there, it is an ordinary call, as in
    Java."
  - `Close(TimeSpan)`: "… from a callback on the producer's thread it does not block …; from one run inside `Send` it
    closes with its own timeout, as Java's does there, and the producer is torn down once that `Send` returns."
  - `CommitTransaction`: replace "because it waits for that callback's own report" with "because it waits for that
    callback to end".

- **Resolution:** Fixed in the working tree (uncommitted): the `InitTransactions`, `BeginTransaction`, `CommitTransaction`, `AbortTransaction` and `Close(TimeSpan)` remarks of `IProducer` / `IAsyncProducer` are limited to a callback on the producer's own thread, state the inside-`Send` case, and give the new reason ("what it waits for needs the thread the callback blocks" / "waits for that callback to end").

---

### 140-D3 — Fix if cheap — "while it runs, the producer sends and completes nothing else", said of every callback

- **Where:**
  - `ICallback.cs:32-33`: "While it runs, the producer sends and completes nothing else, so it should be fast." It
    comes right after the three places the callback runs, and two of them are not the I/O thread.
  - `CLAUDE.md:1494-1496`: "a refused record's callback can overlap one on the I/O task, as in Java. While it runs,
    the producer sends and completes nothing else, so a slow callback delays all its sending".
  - `ffi-marshalling.md:334-335`: "A slow delivery callback delays the producer's sending and every other completion,
    as in Java".
  - `ChaosRecordOutcomes.cs:118-119`: "It fires on a thread of the producer's, so it only builds the event and queues
    it".
- **Why it is wrong:** it holds only for the I/O task, which runs one callback at a time (BH:4222-4228). Elsewhere:
  - **Inside `Send`:** a refused record's callback runs on the caller's thread (`ProducerSendMarshal.cs:89-98`) while
    the I/O task goes on sending and completing. `CLAUDE.md`'s preceding sentence itself says the two overlap.
  - **On a task of the producer's** (a record the async `Send` queued, `rust/src/ffi/producer/mod.rs:2920-2925`): only
    that task waits.
  - **In the chain on the pump:** the trampoline has already returned to the core, so only the completions behind it
    wait (`DeliveryReporter.cs:104`, `:111`).
  - **Java hedges it:** "callbacks will generally execute in the I/O thread of the producer and so should be
    reasonably fast or they will delay the sending of messages from other threads" (`KafkaProducer.java:1022-1025`).
  - **The grpc comment:** a refused record's callback fires inside `Send`, on the gRPC caller's thread.
- **Fix:**
  - `ICallback.cs`: "While it runs on the I/O thread, the producer sends and completes nothing else".
  - `CLAUDE.md`: the same, with "I/O task".
  - FM: "A slow delivery callback on the I/O task delays …; one in the chain delays the completions behind it".
  - grpc comment: "It can fire on the producer's I/O thread, so …".

- **Resolution:** Fixed in the working tree (uncommitted): "sends and completes nothing else" is said only of the I/O task in `ICallback.cs`, `CLAUDE.md` and FM §A1; the grpc comment says "It can fire on the producer's I/O thread".

---

### 140-D5 — Fix if cheap — where the callback runs, stated inconsistently

- **(a) A false "only":** `CLAUDE.md:1727-1729` says "A real producer's delivery callbacks do not go through it: …
  Only the completions waiting behind an `IAsyncCallback` on `AsyncKafkaProducer` run there."
  - Every `IAsyncCallback` record is handed to the chain and runs on the pump, even with nothing ahead of it:
    `DeliveryReporter.cs:89` and `:96` keep it off the run-now path, and `:108-111` post it to the pump.
  - FM:322-324 states it correctly ("the chain: an async callback, and every completion that waits behind it"), as
    `IAsyncCallback.cs:27` does.
  - Fix: "Only the chain on `AsyncKafkaProducer` runs there: an `IAsyncCallback`, and every completion that waits
    behind one."
- **(b) Two-place lists that leave out the third place**, a task of the producer's for a record the async `Send`
  queued:
  - `CLAUDE.md:843`, the `Callback` row: "on the core's I/O task, or inside `Send` on the caller's thread for a record
    the core refuses there".
  - `ffi-marshalling.md:229-232`, §0.3: "on its I/O task, or inside the send that refused the record".

  Four other places list all three: `CLAUDE.md:1489-1492`, FM:325-329, FM:900-903 and `ICallback.cs:29-32`.
- **(c) The real producers' mechanism stated for both implementations.** The XML summaries now say "a thread of the
  producer's", which is true for both. The rule-file sketches still describe the real producers only:
  - `CLAUDE.md:331`, the `IProducer` sketch, which also covers `MockProducer`: "the callback fired on the producer's
    I/O task". `MockProducer` runs it on its completion thread (`NativeProducer.cs:105`).
  - `CLAUDE.md:300-301`, the `IAsyncProducer` sketch: "Fires where the core completes the record (on the pump behind a
    running IAsyncCallback)". `AsyncMockProducer` always runs it on its pump.
  - `CLAUDE.md:394`: "one synchronous handle per producer". The mocks register one asynchronous `Callback_t` per record
    (`ProducerSendMarshal.cs:76-81`).
- **(d) `ICallback.cs:83-84`** says "For a record refused in `Send` it leaves `Send`, or ends the asynchronous
  `Send`'s first stage, as in Java." It leaves out what `CLAUDE.md:1548` states. Behind a running `IAsyncCallback`,
  the refused record's callback runs later in the chain, and its throw is only traced: `ArriveSync` returns without
  setting `outErr` (`DeliveryState.cs:461-464`), and `Finish` frees the report (`:566-571`). So the first stage
  completes normally.

- **Resolution:** Fixed in the working tree (uncommitted): (a) the "only" now names the whole chain; (b) the queued-record task added to the `Callback` row and FM §0.3; (c) the CLAUDE.md sketches split real vs mock; (d) `ICallback` Throwing covers the behind-an-async-callback case (only traced).

---

### 140-D6 — Fix if cheap — FM's rule for the mock's callback names the synchronous constructor

- **Where:** `ffi-marshalling.md:1011` ("Build the `ProducerRecord_t` first, then `Callback_new_err`, then send") and
  `:1014` ("If `Callback_new_err` fails, no handle exists").
- **Why it is wrong:**
  - The mocks register with `kafka_producer_Callback_new_async_err` (`NativeMethods.cs:1090-1091`,
    `DeliveryState.Register`).
  - Since M27/P3, `Callback_new_err` is the synchronous constructor the real producers use (`NativeMethods.cs:1098-1099`).
  - So under the new heading "a mock's per-record `Callback_t`", the rule names the other constructor. The bullet
    above (FM:925) was corrected; these two were not. The name was already wrong at HEAD.
- **Fix:** write `Callback_new_async_err` in both places.

- **Resolution:** Fixed in the working tree (uncommitted): FM's mock rule names `Callback_new_async_err` in both places (verified against `NativeMethods.cs:1090-1091`).

---

### 140-D8 — Decide (the owner's text) — the proposed root `CLAUDE.md:144` sentence (REVIEW §7)

- **Verified as accurate:** the core offers both forms.
  - `kafka_producer_Callback_new`, the synchronous form (`callback.rs:30-45`; `confluent_kafka.h:45182-45206`;
    BH:57893-57921).
  - `kafka_producer_Callback_new_async`, the queued form (`callback.rs:47-75`, `:841`).
  - The synchronous form is called where the record completes and is complete when it returns, with no `callback_id`
    and no report (BH:4205-4228).
- **Two gaps:**
  1. The list of places, "on its I/O task, or inside the `send` that refused the record", leaves out two:
     - a `MockProducer` calls it inside the call that completes the record (`complete_next`, a `flush`;
       BH:4226-4227);
     - a record `send_cb` queued is refused on a task of the core's own (BH:57398-57402).
  2. The sentence keeps "a `_cb` function queues them" with no exception. But `send_with_callback_cb` calls a
     synchronous callback inside the call, on the calling thread, for a record refused at once (`mod.rs:2893-2909`).
     The proposal attaches its exception only to "callbacks fired by Rust background tasks".
- **Suggested:** "… a `_cb` function queues them; callbacks fired by Rust background tasks are queued too (a delivery
  callback registered with `kafka_producer_Callback_new_async`). The exception, from a blocking or a `_cb` function
  alike, is a delivery callback registered with `kafka_producer_Callback_new`: the producer calls it itself where it
  completes the record, as Java calls `onCompletion`. A `KafkaProducer` calls it on its I/O task, or, for a record that
  fails inside `send`, inside that `send`, on the thread running it (a task of the producer's for a record `send_cb`
  queued). A `MockProducer` calls it inside the call that completes the record. It is complete when it returns, with
  no `callback_id` and no `__set_callback_result`." Keep REVIEW's "(a queued callback)" after "Once a callback
  finishes".

- **Resolution:** Revised in REVIEW.md §7 (still not applied to root CLAUDE.md): covers blocking and `_cb` functions, the calling thread of a `send_with_callback_cb` that refuses at once, the queued-record task, and the `MockProducer` case.

---

### 140-D4 — Decide — the refused-record deviation is withdrawn in full, but its async-queued part remains

- **Where:**
  - `CLAUDE.md:1521-1525`: "A call from that task follows the in-callback rules, where Java's runs inside `send` (the
    core's recorded difference). … *(The recorded deviation that ran it later, on the completion thread, is withdrawn:
    its condition, the core running the callback of a record it refuses inside the send call, is met.)*"
  - `ICallback.cs:28-32`: "it runs where the producer completes the record, as Java's does: … on one of the producer's
    threads for a record the asynchronous `Send` queued and the producer then refuses".
  - `ICallback.cs:68-77`, the **Inside it** paragraph.
- **Verdict on the "Goes when":** it is met in part.
  - **Met** for a record refused inside the call: the blocking `Send` (BH:4224-4226), and the async `Send`'s inline
    try, which `send_with_callback_cb` runs inside `in_send` (`mod.rs:2893-2909`).
  - **Not met** for a record the async `Send` queued. The core refuses that record after `Send` returned, on its
    submission task or on the record's own task (`mod.rs:2920-2925`, BH:57398-57402). The core counts that callback as
    one on its I/O thread: a WARNING-recorded contract change in the core (BH:57410-57416; `IoTaskCallback::enter`,
    `callback.rs:386-412`, `:429`).
- **What a user sees:** .NET sets its in-callback marker on that task too, because the task is not inside a `Send` of
  this thread (`DeliveryState.cs:466-471`). So, from that callback:
  - `Flush` throws Java's deadlock message;
  - `Close` closes with 0 ms and writes Java's self-join warning. The core says this means "aborting the records still
    buffered" (BH:57413);
  - `PartitionsFor` and the five transaction calls end after `max.block.ms`.

  Java runs that callback inside `send`, on the caller's thread, where all of these are ordinary calls. This remaining
  difference is visible on `AsyncKafkaProducer`.
- **What the draft does:** it mentions the difference only as "(the core's recorded difference)", without the Why and
  Goes when of a recorded deviation, which the old text had. The public doc calls this case "as Java's does", and
  promises Java's behaviour only to "a callback run inside `Send`".
- **Suggested:**
  - Narrow the deviation instead of withdrawing it: "*(recorded deviation, for a record the async `Send` queued: Java's
    `doSend` runs the callback inside `send`, on the caller's thread, where these calls are ordinary; here it runs on a
    task of the producer's, where the in-callback rules apply. Why: the core sends a queued record on a task of its own
    and counts that callback as one on its I/O thread (`kafka_producer_Producer_send_with_callback_cb`'s notes). Goes
    when: the core runs it as inside the caller's send)*".
  - In `ICallback.cs`, drop "as Java's does" for this third case, or add that Java runs it inside `send`, so the rules
    for a callback on the producer's thread apply there.

- **Resolution:** Resolved per the user's decision (narrow), uncommitted: `dotnet/CLAUDE.md` withdraws the deviation only for a record refused inside the call and records a narrowed deviation (Why, Goes when) for a record the async `Send` queued; `ICallback.cs` no longer says "as Java's does" for that case; FM §A7 points to it.

---

### 140-D7 — Fix if cheap (a test edit, so it needs approval) — test names and a class summary that Stage 3 made false

C1's new name matches its body. The same kind of mismatch is left in these places:
- `PublicProducerInCallbackTests.cs:73`, `Flush_FromADeliveryCallback_ThrowsJavasDeadlockMessage`: the sync row
  asserts that no exception is thrown (`:100-101`).
- `:117`, `Flush_FromADeliveryCallback_TracesJavasDeadlockMessageAsAnError`: the sync row asserts that nothing is
  traced (`:140`).
- `:155`, `PartitionsFor_FromADeliveryCallback_EndsAfterMaxBlockMs_WithTheCallbackTimeout`: the sync rows assert the
  core's metadata timeout, not the callback timeout (`:186`).
- `:202`, `Close_FromADeliveryCallback_ClosesWithAZeroTimeout_AndTearsDownAfterTheCallback`: the sync rows close with
  their own timeout and trace no override (`:265`).
- `PublicProducerTransactionTests.cs:528`, `TransactionCall_FromASyncDeliveryCallback_EndsAfterMaxBlockMs`: the sync
  rows assert an ordinary call that ends within `MaxBlockMs - 50` (`:587-590`).
- `PublicProducerSendWithCallbackTests.cs:312`, `SyncSend_FromADeliveryCallback_WaitsOnThePumpAndDoesNotDeadlock`: the
  body asserts that every nested callback ran on the caller's thread (`:347-348`). No pump is involved.
- The class summary of `PublicSyncProducerKafkaFutureTests.cs:34-38`: "the delivery callback runs on the completion
  thread before Get returns". Its real-producer test (`:160`) now asserts that the callback ran inside `Send`, on the
  caller's thread (`:197`).

**Fix:** split the sync rows into tests named after what they check, or give each test a name that holds for both
rows. Limit the class summary to the mock.

- **Resolution:** Resolved per the user's decision (rename), uncommitted: the four `PublicProducerInCallbackTests`, the transaction test and the nested-send test renamed to what they check, and `PublicSyncProducerKafkaFutureTests`' summary fixed; names and comments only.

---

## Docs round — re-review, resolved

#### 140-D9 — Fix if cheap — the D3 fix says a queued record's task holds only that send, but the submission task holds every record queued after it

- **Where:**
  - `CLAUDE.md:1499-1500`: "one inside `Send` or on a queued record's task holds only that send".
  - `ffi-marshalling.md:337`: "one inside `Send`, or on a queued record's task, delays only that send".
- **Why it is wrong:** the core refuses a queued record on one of two tasks, and BH:57398-57402 names both: "When that
  is the submission task (not the record's own, which it gets once it waits for metadata or memory)".
  - **When the submission task refuses a record:** the submission task retries every queued record in FIFO order
    (`submission_loop`, `mod.rs:969`). An unknown topic is `WouldBlock` and requests the metadata, and "the next attempt,
    once the response is in", runs the full send (`try_send`'s docs, `kafka_producer.rs:2389-2405`). A record that is
    too large is then refused on the submission task.
  - **What waits while that callback runs:** the submission task hands nothing over. Every record queued after it waits,
    with its first stage pending. So does a `Flush`, `Close` or transaction call from any thread, because each first
    pushes a barrier onto that queue (`drain_submitted_sends`, `mod.rs:801-828`).
- **Fix:** "one inside `Send` holds only that `Send`; one on a queued record's own task, only that record; one on the
  producer's submission task, every record queued after it, and the drain of a `Flush`, `Close` or transaction call".

- **Resolution:** Fixed in the working tree (uncommitted): CLAUDE.md and FM §A1 now say per task what a slow callback holds; the submission task holds every record queued after it and the drain of a `Flush`, `Close` or transaction call.

---

#### 140-D10 — Fix if cheap — "a callback run inside `Send` makes ordinary calls" is false when that `Send` was itself called from a callback of the producer

This was already in the first draft, and I missed it in the docs round. The D2 fix copied it into five more public
remarks.

- **Where:**
  - `ICallback.cs:78-79`: "A callback run inside `Send` is not on the producer's thread: there every call behaves as
    anywhere else, as in Java, and `Close` closes the producer, which finishes releasing it once that `Send` returns."
  - `ffi-marshalling.md:1215-1223`: "**Not in a callback: a callback run inside this thread's own `Send`** … as Java's
    `doSend` runs it on the caller and the core does not count it … None of the three rules above applies".
  - `CLAUDE.md:1707-1708`: "From a callback run inside `Send` for a record refused there they are ordinary calls, as in
    Java."
  - The D2 remarks: `IProducer.cs:84-85` and `:387-389`; `IAsyncProducer.cs:158-159`, `:259-260`, `:286-287` and
    `:447-449`.
- **Why it is wrong:**
  - **.NET keeps the outer marker.** `ArriveSync` only skips *setting* the marker for a refusal inside this thread's own
    send. It keeps the marker the thread already had and restores it afterwards (`DeliveryState.cs:467-471`, `:491`).
  - **So the nested callback is still in a callback.** This holds when the `Send` is called from a callback of the same
    producer on its own thread (the I/O task, a core task, or the pump, where `_completion.IsCurrentThread` holds), or
    from an `IAsyncCallback` after an `await` (the `AsyncLocal` flag). `InCallback` is then true
    (`NativeProducer.cs:1009-1011`):
    - `Flush` throws;
    - the waits are bounded by `max.block.ms`;
    - `Close` takes `CloseFromCallback` before `InsideOwnSend` is tested (`NativeProducer.cs:1270-1279`, `:1296-1305`).
  - **The core does the same:** "inside one, the marker stays what it is (a callback fired by a `send` made from an I/O
    task callback is still on that task)" (`callback.rs:390-395`). The FM bullet cites `:377-390` for the opposite.
  - **So does Java,** because that nested `doSend` runs on the I/O thread.
  - **`ICallback.cs` contradicts itself.** At `:76-77` it describes exactly this case, a `Send` from a callback that
    waits out `max.block.ms`. That `Send`'s refused record then runs its callback on the producer's thread, and the next
    sentence says such a callback is not on it.
- **Fix:** qualify the statement once, in FM and `CLAUDE.md`, and in the public remarks by reference. For example: "A
  callback run inside a `Send` that was not itself called from a callback of this producer …". In FM, add: "unless the
  thread was already in a callback of this producer: the marker is kept (`DeliveryState.cs:467-471`), as the core keeps
  its own (`callback.rs:390-395`)".

- **Resolution:** Fixed in the working tree (uncommitted): ICallback, FM §A7, CLAUDE.md (transactions, Close/Dispose) and the IProducer/IAsyncProducer remarks limit the ordinary-call case to a `Send` not itself called from a callback of the producer; FM cites `DeliveryState.ArriveSync` and `callback.rs:390-395`.

---

#### 140-D11 — Fix if cheap — three small inconsistencies the fixes introduced

- **(a) `IAsyncProducer.cs:446-449` (`Close(TimeSpan)`)** now says "Called from inside a delivery callback on the
  producer's own thread it does not block". That drops the `IAsyncCallback`-after-`await` case, which the old wording
  ("from inside a delivery callback") covered.
  - There, `Close` still closes as for `TimeSpan.Zero` and returns at once: `CloseWithCallbackWithin` tests
    `InCallback`, which includes the `AsyncLocal` flag (`NativeProducer.cs:1011`, `:1270-1274`).
  - `CLAUDE.md:1575-1579`, the async form ("after an `await` too: … `Close` closes with a 0 ms timeout"), and
    `CommitTransaction`'s remark (`IAsyncProducer.cs:257-258`) keep that case.
  - Fix: "…on the producer's own thread, or from an `IAsyncCallback` after an `await`, it does not block…".
- **(b) `IProducer.cs:81-82` (`InitTransactions`)** says "a delivery callback that runs on the producer's own thread
  (its I/O thread or its completion thread)".
  - A `KafkaProducer` never runs a delivery callback on its completion thread. It runs them on the I/O task or inside
    `Send`; that thread runs only `_cb` completions.
  - The only callbacks on a completion thread are `MockProducer`'s, and for those the same paragraph says the five
    calls complete (`:86-87`).
  - Fix: "(its I/O thread)".
- **(c) `CLAUDE.md:300-302`, the `IAsyncProducer` sketch,** says "Fires on a thread of the producer's, …
  AsyncKafkaProducer where the core completes the record".
  - For a record refused inside the async `Send`'s inline attempt, the place where the core completes the record is the
    caller's thread.
  - The XML summary keeps that exception (`IAsyncProducer.cs:334-335`, "inside `Send` for a record refused there").
  - Fix: add "(inside `Send`, on the caller's thread, for a record refused there)".

**Verdict (docs re-review): 3 new findings, all fix if cheap: 140-D9, 140-D10 and 140-D11.** The resolutions of D1–D8
and of the §8(b) premise hold. D4 is correct as narrowed, and the D7 renames hold in every row with no test logic
changed.

- **Resolution:** Fixed in the working tree (uncommitted): (a) `IAsyncProducer.Close(TimeSpan)` covers an `IAsyncCallback` after an `await`; (b) `IProducer.InitTransactions` says "(its I/O thread)"; (c) the CLAUDE.md `IAsyncProducer` sketch has the inside-`Send` exception. D8 nit also applied in REVIEW §7.

---

## Docs round — second re-review, resolved

#### 140-D12 — Fix if cheap — the new XML qualifiers say "a delivery callback" where the rule is per producer

- **Where:**
  - `IProducer.cs:85-86` (`InitTransactions`): "unless that `Send` was itself called from a delivery callback";
  - `IProducer.cs:390-391` (`Close(TimeSpan)`): the same;
  - `IAsyncProducer.cs:159-160` (`InitTransactions`) and `:451` (`Close(TimeSpan)`): the same;
  - `IAsyncProducer.cs:261` (`CommitTransaction`) and `:288` (`AbortTransaction`): "a `Send` not called from a
    callback".
- **Why it is wrong:** the detector is per producer.
  - The marker holds a producer's `DeliveryReporter` and is compared by reference (`DeliveryState.cs:119`). FM §A7 says
    so: "a call to producer B inside producer A's callback is not in one of B's". The async flag also belongs to one
    producer (`DeliveryReporter.cs:44`). The core keeps its own marker per producer too (`callback.rs:386-388`).
  - So when producer B's delivery callback calls `A.Send` (a dead-letter producer, say), and A refuses the record inside
    that `Send`, A's callback runs with B's marker. For A, `InCallback` is false, so A's calls are ordinary, and
    `A.Close(timeout)` takes `CloseInsideOwnSend` and keeps its timeout (`NativeProducer.cs:1296-1305`, `:1385-1400`).
  - The four "unless … called from a delivery callback" sentences say the opposite. The two "not called from a callback"
    sentences leave that case unstated.
  - `ICallback.cs:78`, `CLAUDE.md:1711`, `:1771` and FM:1222-1223 already say "of this producer" or "of the producer".
- **Fix:** write "a delivery callback of this producer" (or "a callback of this producer") at the six sites.

- **Resolution:** Fixed in the working tree (uncommitted): every new IProducer/IAsyncProducer qualifier says "of this producer", matching ICallback, CLAUDE.md and FM.

---

#### 140-D13 — Fix if cheap — FM §A6 still states the unqualified rule that D10 fixed in §A7

- **Where:** `ffi-marshalling.md:992-995`, the **In a callback** bullet of the synchronous `Callback_t` rule: "…except
  for a record refused inside this thread's own send, which is not a callback, as Java's `doSend` runs it on the
  caller."
- **Why it is wrong:** this is the D10 claim at a site the fix did not reach. When that send was itself called from a
  callback of this producer, the outer marker is kept (`DeliveryState.cs:467-471`), and the refused record's callback is
  in a callback, as FM §A7's own "Not in a callback" bullet now says (FM:1222-1226). So the two sections of FM disagree.
- **Fix:** add "unless that send was itself called from a callback of this producer, whose marker is kept (§A7)".
- **The same wording outside the draft:** the committed comment at `DeliveryState.cs:60-62` says "…runs its callback
  here, which is not a callback of the producer's…". Fix it with the same words if convenient.

**Verdict (docs second re-review): 2 new findings, both fix if cheap: 140-D12 and 140-D13.** The D9, D10, D11 and D8
fixes are true at every site they touch. No other inconsistency was found in the draft.

- **Resolution:** Fixed in the working tree (uncommitted): FM §A6's "In a callback" bullet and the `DeliveryState.cs` comment now keep the marker when the `Send` was itself called from a callback of this producer, as FM §A7 says.
