# P9: the issues the review resolved (Critic 158)

Copied at the end of P9 (2026-12-01) from `COMMENTS.DONE.158.md` at the repository root: the issues found in the
review of P9, each with the fix that resolved it, in issue order. The review took three rounds.
- Round 1 found 158-1 to 158-5.
- Round 2 confirmed their fixes and found 158-6.
- Round 3 found none.

The commits and the gate are in `javascript/design/current/consumer/P9.md`, "Result".

## Issue 158-1: on Node 22, a producer made inside another producer's pending callback carries that callback's mark in its own callbacks
- **Commit**: `af8ce7baf` javascript: a send callback's mark, so flush() and close() answer after an await too
- **File**: `javascript/src/internal/callback_mark.ts:44` (`outer: marks.getStore()`);
  `javascript/src/producer/kafka_producer.ts:421` (`native.producerCreate(config)`, run in the caller's async
  context); the threadsafe function it makes, `javascript/native/callback_queue.c:94`
  (`napi_create_threadsafe_function(env, NULL, NULL, ...)`, with no async resource of its own)
- **Severity**: Behavior Mismatch, low. Fix if cheap (it is: one wrap and one test).
- **Reference**: rules `0927b761e`, Q46 bullet ("added to the producers already marked"), which P9.md §4 scopes to
  "a callback of producer B that runs inside producer A's callback, from B's `send()` pump"; Java's
  `KafkaProducer#flush` and `KafkaProducer#close(Duration,boolean)`, which test
  `Thread.currentThread() == this.ioThread`, A's own I/O thread; README.md:321-322 ("Another producer's `flush()`
  and `close()` ... are not refused").
- **Description**: on Node 22's default `AsyncLocalStorage` (async_hooks), the threadsafe function's resource takes
  the async context of the code that constructs the producer, and B's drain (`call_js`) runs in it. So when B is
  constructed inside A's callback while that callback is pending (a dead-letter producer made lazily after an
  `await`, say), every callback B's drain runs later gets `outer` = A's mark. While A's callback is pending,
  `A.flush()` from B's callback rejects with Java's flush `KafkaError`, and `A.close()` there becomes the
  zero-timeout close, with the "Overriding close timeout 9223372036854775807 ms" warning, failing A's pending records
  "forcefully", though B's callback doesn't run inside A's callback. Under `--experimental-async-context-frame`
  (Node 24's default) the drain runs with no store, so the same program isn't refused: the answer depends on the
  Node version. `created_inside2.js` (A's callback stays pending 1.5 s; B's callback calls A's method):
  - B made inside A's callback, Node 22: `flush()` rejected with `KafkaError`; `close()` resolved after 925 ms, with
    the override warning.
  - B made at the top level, Node 22: both resolved after about 2430 ms, once A's callback ended (Java's outcome).
  - B made inside A's callback, under the flag: `flush()` resolved after 2451 ms.
  - `created_inside.js` shows why: a user `AsyncLocalStorage` store set around B's construction is the store in B's
    callback on Node 22 (`"created-in-A"`), and `null` under the flag.

  Python's asyncio producer looks to have a similar artifact by its code, not run here (the checkout's extension
  doesn't load against the current core): B's first async call installs its wake through `loop.add_reader`, whose
  handle keeps that call's context, so a B first used inside A's callback task pumps with A's id in
  `_in_async_callback` for good. That doesn't make the JS behaviour right: Java and Node 24 don't refuse, and the
  README says another producer isn't refused.
- **Expected**: B's drains carry no mark of the code that constructed B; only B's pump inside A's callback stacks.
  For example, construct the native producer outside every mark, through a helper of `callback_mark.ts` that runs
  `fn` under `marks.run(undefined, fn)` (or `marks.exit(fn)`), around `native.producerCreate(config)`. A sketch of
  it on a scratch `dist/` gave, for the inside case on Node 22, `resolved after 2474 ms` (flush) and
  `resolved after 2428 ms` (close), as at the top level; the 13 P9 unit tests passed 13 of 14 runs with it (one
  failure whose log I didn't keep, against 62 of 62 without it), so rerun them on the real change. A unit test: B
  constructed inside A's pending callback, B's callback calls `A.flush()`, which resolves once A's callback ends.
  The README sentence also wants the exception it doesn't state: in B's callback run from B's `send()` pump inside
  A's callback, A's `flush()` is refused (the unit test "marks stack" pins it).
- **Actual**: refused, or closed at once, on Node 22 only.
- **Resolution**: new commit `7fa025ea1`, with its fix-up `2e5a5da68` (the rule linter's mutation test followed the MockProducer constructor's new line) (javascript: a client built inside a send callback runs its callbacks outside that callback's mark): `outsideMarks(fn)` (`marks.exit`) in `src/internal/callback_mark.ts` around `producerCreate`, `mockProducerCreate`, `consumerCreate` and `mockConsumerCreate`; a unit test builds a KafkaProducer, a MockProducer and a MockConsumer inside A's pending callback (each case fails without its wrap since `c0286c396`, the MockProducer case through the callback of a send its `flush()` completes on the core's task, which runs from the mock's drain; a KafkaConsumer needs a broker to run a callback); the README states the stacked exception. The P9 unit tests passed 20 of 20 runs on it.

## Issue 158-2: nothing tests what the close made from a callback does once the core answers
- **Commit**: `af8ce7baf`
- **File**: `javascript/src/producer/kafka_producer.ts:894-900` (`#closeInCallback`'s completion: `#closeSerializers()`
  on `closedNow`, `warn(error)`)
- **Severity**: Missing test, medium-low. Fix if cheap (two short unit tests).
- **Reference**: rules `0927b761e` ("an error in the core's later answer goes to `process.emitWarning`");
  `KafkaProducer#close(Duration,boolean)` closes `keySerializerPlugin` and `valueSerializerPlugin`; P9.md §4 ("The
  core's answer closes the serializers when it closed the producer, and an error in it goes to `warn()`");
  definition-of-done §3.
- **Description**: two mutants of the compiled `dist/producer/kafka_producer.js` each survive the whole of
  `test/unit/producer/kafka_producer.test.js` (131 passed, 1 skipped): `this.#closeSerializers()` in that completion
  replaced by `void 0`, and `warn(error)` replaced by `void error`. No integration test closes a serializer after a
  close made from a callback either. The code itself is right: `serde_close_order.js` shows the serializers closed
  once the callback settled (after an `await`), and `close_warn.js`, with `native.faultNext('close')` before
  `close({ timeout: 0 })` in the callback, shows the close resolving and "Error: Node-API call failed: converting a
  close's answer (unknown error)" reaching `process.emitWarning`. A regression there would leave a serializer, a
  Schema Registry client's say, never closed, or drop the error silently.
- **Expected**: two tests in `kafka_producer.test.js`. A producer whose key and value serializers record `close()`,
  closed from a callback after an `await`: neither is closed when `close()` resolves, and each is closed once after
  the callback settled. And `native.faultNext('close')` before the in-callback close: `close()` resolves, and the
  failure arrives as a process warning, its message asserted in full.
- **Actual**: neither is tested.
- **Resolution**: fix-up `73e47f530` of `af8ce7baf`: the two tests (serializers closed once each only after the callback settled; `faultNext('close')` reaching `process.emitWarning` with "Node-API call failed: converting a close's answer (unknown error)"), each failing on its mutant.

## Issue 158-3: four texts say the in-callback close answers only once the callback has reported; in the drain's synchronous part it doesn't wait
- **Commit**: `af8ce7baf` (the comment); `aa37065a4` (the docs)
- **File**: `javascript/src/producer/kafka_producer.ts:878-883` ("the core's answer comes only once the callback has
  reported, so it closes the serializers then"); `javascript/design/current/producer/DECISIONS.md:450-451` (entry
  55: "The core's close waits for every callback's report, this one's included, so its answer, which closes the
  serializers, comes once the callback has reported"); `javascript/src/producer/producer.ts:351-352` (the
  deviation's "Why: the core's close waits for the callback's report"); and `javascript/README.md:310-312` ("the
  producer finishes closing, and closes its serializers, once the callback has returned or its Promise has
  settled"), which reads the same way for a callback that returns a Promise. The commit message of `af8ce7baf` says
  it too.
- **Severity**: false claim in a comment and docs, low.
- **Reference**: `rust/src/ffi/producer/mod.rs`: `kafka_producer_Producer_close_with_timeout_cb` reads
  `client.in_callback()` and passes it to `with_drain_cb`, whose `wait_for_reports(result, ReportWait::Always,
  in_callback)` waits only when `!in_callback`.
- **Description**: in a callback's synchronous part, run in the core's drain, the core sees the callback, so its
  close doesn't wait for the reports: its answer, and the serializers' close, come as soon as the close ends, before
  a Promise the callback returned has settled. `serde_close_order.js`, `close()` then a 1 s wait inside the
  callback's Promise: in the synchronous part, `close()` resolved at 324 ms, the serializers closed at 325 ms and the
  callback settled at 1326 ms; after an `await`, the serializers closed at 1341 ms, when the callback settled. The
  behaviour is fine (closer to Java's, which closes them before it returns); the texts are not.
- **Expected**: they say that after an `await`, or in a callback that waited for its turn, the answer waits for the
  callback's report, while in the drain's synchronous part the core answers without waiting for it. The deviation's
  Why can be that `close()` resolves before the core's answer, which after an `await` waits for the callback's
  report.
- **Actual**: each says the answer always waits for the report.
- **Resolution**: fix-up `1f79b8a60` (the `#closeInCallback` comment) and reword `33dbd5a16` of `af8ce7baf`; fix-up `6fcf93e72` of `aa37065a4` (README, DECISIONS.md entry 55, the deviation's Why on `close({ timeout })`).

## Issue 158-4: the README still says flush() and close() inside the callback's Promise wait for it
- **Commit**: `aa37065a4` (kept the sentence; it predates P9)
- **File**: `javascript/README.md:284-286`
- **Severity**: stale doc, low.
- **Reference**: P9.md §6 (the send-callback section, about lines 276 to 311, changes); the same section's
  paragraph at README.md:300-315.
- **Description**: "Do not wait inside the callback's Promise for `flush()` or `close()` of the same producer: they
  wait for it." Since P9 a `KafkaProducer`'s `flush()` there rejects and its `close()` resolves at once, as the
  paragraph fourteen lines below says, so the section contradicts itself. Only a `MockProducer`'s still wait.
- **Expected**: the sentence goes, or says that awaiting the record's own future, or a later one's, still waits for
  the callback. The lines predate P9, so the fix is a new commit, not a fix-up of `aa37065a4`.
- **Actual**: "they wait for it".
- **Resolution**: new commit `85164153b`: the sentence now names awaiting the future of the callback's own record or a later one.

## Issue 158-5: the README's "about 48 ns" for each Promise is the cost of each await
- **Commit**: `aa37065a4`
- **File**: `javascript/README.md:325-327`
- **Severity**: inaccurate doc figure, low.
- **Reference**: P9.md §3 ("3 million awaits took 82 ms before and 228 ms after").
- **Description**: "On Node 22, once a process has run a marked callback, each Promise it makes costs a little
  more, about 48 ns". The plan's probe timed 3 million `await`s, and with the promise hook on an `await` costs more
  than making a Promise. `promise_cost.js`, Node v22.23.5, 3 million each after a warm-up, a fresh process per row,
  twice, before and after one `AsyncLocalStorage.run()`: `await null` 23 → 73 ns (+50); `Promise.resolve(i)` 5.6 →
  22.1 ns (+16.5); `new Promise((r) => r(i))` 13.2 → 38.3 ns (+25).
- **Expected**: "each `await` it runs costs about 50 ns more" (or each Promise about 20 ns, each `await` about 50).
- **Actual**: 48 ns per Promise, two to three times the measured cost of one.
- **Resolution**: fix-up `96f7965bb` of `aa37065a4`: about 50 ns per `await` and 16 to 25 ns per Promise; no other P9 doc gave a number.

## Issue 158-6: the 158-1 test's MockProducer case can't fail, and a MockProducer does run callbacks from its drain: its flush() completes the waiting sends on the core's task
- **Commit**: `7fa025ea1` javascript: a client built inside a send callback runs its callbacks outside that callback's mark
- **File**: `javascript/test/unit/producer/kafka_producer.test.js:847-850` (the comment: "a MockProducer runs its
  callbacks inside completeNext() and send(), in the caller's context, so its case shows the outcome, not the wrap")
  and `:863-869` (the MockProducer case's `deliver`, which completes the record with `b.completeNext()`); the commit
  message of `7fa025ea1` says the same, and so does the resolution of 158-1 in `COMMENTS.DONE.158.md`.
- **Severity**: weak test, and a false claim in a test comment and a commit message; low.
- **Reference**: Java's `MockProducer#flush` (`while (!this.completions.isEmpty()) completeNext();`), which the FFI's
  mock follows; `src/producer/mock_producer.ts` `flush()` calls `native.producerFlush`, so the core's
  `kafka_producer_Producer_flush_cb`, whose `with_drain_cb` runs the flush on the core's task: the callbacks of the
  sends it completes reach JavaScript through the mock's drain (`call_js`), not inside the call, as those of
  `completeNext()` and `send()` do (their `native.producerPump`).
- **Description**: `mock_inside.js`: a `MockProducer` built inside A's pending callback (A held 1.5 s), one record
  sent with a callback that calls `A.flush()`, then completed from the top level:
  - by `completeNext()`: `resolved after 1870 ms` at `aa37065a4` (no wrap) and `resolved after 1825 ms` at
    `2e5a5da68`, so that path can't tell the two apart;
  - by `await mock.flush()`: `rejected KafkaError` at `aa37065a4`, `resolved after 1822 ms` at `2e5a5da68`;
  - by `close()`: the callback never runs, as Java's mock's `close()` completes nothing.

  So the mock's `outsideMarks` matters, for the sends `flush()` completes, and the test doesn't pin it. Mutants of
  `2e5a5da68`'s compiled `dist/`, the new test alone: without the `KafkaProducer` wrap it fails (its case), without
  the `MockConsumer` wrap it fails (its case), without the `MockProducer` wrap it passes; with the case's
  `b.completeNext()` changed to `await b.flush()`, it passes as is and fails without the `MockProducer` wrap, with
  "KafkaError: KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to
  deadlock., A's callback ended: false".
- **Expected**: the MockProducer case completes its record with `await b.flush()`, so it fails without the wrap,
  and the test comment says the mock runs a callback from its drain when `flush()` completes its waiting sends. A
  fix-up of `7fa025ea1` (the lines are its own), with an `amend!` for the sentence in its message.
- **Actual**: the case uses `completeNext()` and passes either way; the comment and the message say the mock has
  no path through its drain.
- **Resolution**: fix-up `c0286c396` of `7fa025ea1`: the MockProducer case completes its record with `await b.flush()` and fails without the MockProducer wrap (checked on a compiled `dist/`: "KafkaError: KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to deadlock., A's callback ended: false"); the test comment says the mock runs the callback of a send its flush() completes from its drain; reword `cfb6051d4` corrects `7fa025ea1`'s message.
