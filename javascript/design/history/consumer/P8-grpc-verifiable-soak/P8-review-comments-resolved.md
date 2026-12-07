# P8: the issues the review resolved (Critic 157)

Copied at the end of P8 (2026-11-28) from `COMMENTS.DONE.157.md` at the repository root: the issues found in the
review of P8, each with the fix that resolved it, in issue order. The review took four rounds.
- Round 1 found 157-1 to 157-6, and the Manager filed 157-7 from the Critic's notes.
- Round 2 confirmed those fixes and found 157-8 and 157-9, and the Manager filed 157-10 from its findings.
- Round 3 confirmed them and found no new issue, and the Manager filed 157-11 from its wording note.
- Round 4 confirmed 157-11's fix and found no new issue.

## Issue 157-1: the consumer's latency gauges lose their percentiles in the soak's JSONL
- **Commit**: `86bece133` javascript: the soak consumes its own topic beside its producer
- **File**: `javascript/verifiable_clients/soak/soak_metrics.js:116`, with the gauges set at
  `javascript/verifiable_clients/soak/soakclient.js:594` (`consumer.e2e_latency`) and `:701` (`consumer.recovery_ms`);
  the claim at `javascript/verifiable_clients/README.md:142-143`
- **Severity**: Behavior Mismatch
- **Reference**: P8.md item 15 ("each record's end-to-end latency ... as Python's `consumer.e2e_latency` metric per
  partition", "its JSONL metrics"); `python/soak/soakclient.py` `SoakMetrics.LATENCY_GAUGES` and `set_gauge`;
  `python/soak/soak_metrics.py` `LatencyBucket.rollover`
- **Description**: Python records three gauges through its 1 ms histogram (`LATENCY_GAUGES = producer.latency,
  consumer.e2e_latency, consumer.recovery_ms`), so each window of those gauges carries `p50`, `p90`, `p99` and `p999`
  beside `average`, `max`, `total` and `count`. The JS `SoakMetrics.LATENCY_GAUGES` still holds only
  `producer.latency`, so the two gauges P8 adds land in a plain `Bucket` and have no percentiles. The Actor's own run
  shows it (`…/scratchpad/a157/soak2/metrics.jsonl`, first window):
  `"consumer.e2e_latency{partition=0}":{"average":"10.0096...","max":"113","total":"87084","count":"8700"}`, while
  `"producer.latency{partition=0}"` has `"p50":"9","p90":"10","p99":"12","p999":"20"`. A probe over the tip's
  `SoakMetrics` (`setGauge` of each, then `rollover()`) gives the same: percentiles for `producer.latency` only. The
  window's top-level `latency` bucket, which the consumer also feeds, keeps its percentiles; the per-partition
  end-to-end latency and the recovery time lose theirs. So the README's "the same ... JSONL metrics schema" is not
  true of the two gauges, and an analysis reading `consumer.e2e_latency{partition=N}.p99` from a JS soak, as from a
  Python one, finds nothing. Python's
  `test_latency_gauges_record_ms_and_export_seconds` checks that these gauges' p99 is set; its JSONL half has no
  counterpart in `soakclient.test.js`.
- **Expected**: `LATENCY_GAUGES` holds `producer.latency`, `consumer.e2e_latency` and `consumer.recovery_ms`, as
  Python's does, and a test asserts that a `consumer.e2e_latency` window carries `p50` to `p999`. Line 116 blames to
  the producer's soak (`2d423a0b7`), so under P8.md §4 the fix is a new commit.
- **Actual**: both consumer gauges are plain buckets without percentiles.
- **Resolution**: Fixed in 4f78af7b4: LATENCY_GAUGES now holds producer.latency, consumer.e2e_latency and consumer.recovery_ms (Python's three); a soakclient test checks each window carries p50 to p999 and a plain gauge none.

## Issue 157-2: the mock producer tests that compare process-wide slot counts race with garbage collection
- **Commit**: none in the range: tests from the producer phase (`f7bdae8e1`), found while looking at the Actor's
  timing failure (`…/scratchpad/a157/snap2-test-unit.log`, `…/scratchpad/a157/snap3-test-unit.log`)
- **File**: `javascript/test/unit/producer/mock_producer.test.js:1497` (`nativeHeld`), the assertions at `:1594`,
  `:1771`, `:1822` and `:1852`; the same pattern in `javascript/test/unit/producer/kafka_producer.test.js:3699` and
  `:3798`
- **Severity**: Test Gap
- **Reference**: P8.md §4 ("a timing test that fails while another run competes is a finding to report"); the
  counters in `javascript/native/producer.c:176-191` (`static atomic_long`, one set per process)
- **Description**: `nativeHeld()` reads `producerStats()`, whose counts are process-wide, and each test asserts
  `deepEqual(nativeHeld(), base)` with `base` read at its start. A `MockProducer` that an earlier test closed with a
  send it never completed keeps its slot until a garbage collection finalizes it: after such a test the count is
  `slots=1`, and after `gc()` it is `slots=0` (probe `…/scratchpad/c157/probe_slots2.js`). When that collection falls inside a
  later test, the count drops below `base` and the test fails with one slot fewer than `base`, which is exactly the
  failure in the Actor's runs: `{ slots: 1, waits: 0 }` against the expected `{ slots: 2, waits: 0 }`, at `:1771` for
  the timed form (snap3) and the untimed form (snap2). Probe `…/scratchpad/c157/probe_slots.js` replays an earlier test that leaves
  a send uncompleted, then the body of the test at `:1771`, with one `gc()` in its middle: without the `gc()` the
  assertion held in 2 runs of 2, and with it `base {"slots":1,"waits":0} end {"slots":0,"waits":0}` failed in 2 of 2. Under
  load the tests take longer, so a major collection (and the finalizer it runs) is likelier to fall inside one: a race
  in the test, not only load.
- **Expected**: each assertion depends only on what the test itself made, for example by forcing earlier producers
  to be collected before reading `base`, by asserting `waits === base.waits` and `slots <= base.slots`, or by counting
  per producer. A new commit, as the tests are older than P8.
- **Actual**: the outcome depends on when earlier tests' producers are collected.
- **Resolution**: Fixed in f6b9273c7: every unit-project site comparing a process-wide native count (5 in mock_producer.test.js, 1 in kafka_producer.test.js, 2 configStats() in kafka_consumer.test.js) reads its base through settledAfterGc, which collects until the count is stable; a leak the test makes still shows above the base. The Critic's probe failed with the old base and held 3/3 with the new one.

## Issue 157-3: the commitAsync unit test expects a close(0) timeout that Java's client does not give
- **Commit**: none in the range: the P5 test (`e5ae3678b`), found while looking at the Actor's timing failure
  (`…/scratchpad/a157/snap2.log`)
- **File**: `javascript/test/unit/consumer/kafka_consumer.test.js:1410-1465`, the assertion at `:1459` and its comment
  at `:1455-1458`
- **Severity**: Test Gap
- **Reference**: `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#commitAsync`, `#commit`,
  `#awaitPendingAsyncCommitsAndExecuteCommitCallbacks`; `CommitRequestManager#commitAsync` ("Skipping commit of empty
  offsets"); `rust/src/consumer/internals/async_kafka_consumer.rs` `AsyncCommitState::register_async_commit`
- **Description**: The test makes an async commit of offsets, which never completes without a broker, then
  `commitAsync({ callback: null })` and `commitAsync(null)`, and asserts that `close(0)` rejects with "Timed out
  waiting for last pending async commit to complete", "as Java's close records the timeout of the last pending async
  commit". In Java the two trailing commits have nothing to commit, so each completes as soon as the background
  thread has taken it and becomes `lastPendingAsyncCommit`, and `close(0)` waits for nothing. Java's own client (kafka-clients 4.3.1 from the broker
  image, the test's sequence, bootstrap `127.0.0.1:1`, `…/scratchpad/c157/java/NoSleep.java`) returned from `close(0)` 5 times of
  5; with the offsets commit last it threw "Failed to close kafka consumer" caused by a `TimeoutException`, 5 of 5.
  The core rejects because `register_async_commit` chains every later commit behind the one in flight (the Rust-only
  predecessor wait and `ordering_tail`), so the test pins that chaining, not Java. The failure the Actor saw,
  "Missing expected rejection" at `:1459` (snap2.log, where the "Failed invoking asynchronous commit callbacks while
  closing consumer" error that the passing rerun logs, `snap2-unit2.log`, is missing), is Java's outcome. I could not make the core give
  it: 12 runs under 24 busy loops passed, a `close(5000)` also rejected after 5 s, and the offsets commit stayed
  pending for 65 s (`…/scratchpad/c157/probe_commit_async.js`, `…/scratchpad/c157/probe_close_drain.js`). So its cause is not established, and
  the reorder below makes the test agree with Java but does not explain that failure.
- **Expected**: the offsets commit is the last async commit before `close(0)`, the order in which Java's client and
  the core both report the timeout, and the comment states what is asserted. A new commit, as the test is older than
  P8. Whether the core should keep waiting for earlier in-flight async commits behind a later empty `commitAsync()`
  in `close` and `commitSync`, where Java's do not, is a question for the user (a core change, an ask).
- **Actual**: the test asserts the core's outcome under a Java-parity comment.
- **Resolution**: Fixed in 34298506f: the offsets commit is now the last async commit before close(0); the comment explains the CommitOnClose race, and the test accepts either Java-possible outcome in full. A new test pins the drain outcome (no auto-commit, close with time left: callback gets CommitFailedError 'Coordinator unknown and consumer is closing'). No core change.

## Issue 157-4: the verifiable consumer's README leaves out the shutdown_requested Java prints at a normal end
- **Commit**: `3a6472092` javascript: the verifiable consumer, Java's VerifiableConsumer over the binding
- **File**: `javascript/verifiable_clients/README.md:93-106` (the list of differences);
  `javascript/verifiable_clients/verifiable_consumer.js:484-489`
- **Severity**: Missing Requirement
- **Reference**: P8.md item 11 ("Its differences from Java are listed in the README");
  `org.apache.kafka.tools.VerifiableConsumer#main` (`Runtime.getRuntime().addShutdownHook(new Thread(consumer::close))`)
  and `#close`
- **Description**: The JVM runs its shutdown hooks at a normal exit too, so when `run()` returns at `--max-messages`,
  Java's hook prints `shutdown_requested`, after `shutdown_complete`. The JS `ShutdownHook` runs only on a signal, so
  the JS tool's normal end has no `shutdown_requested`. Run against my broker on the same topic,
  `--max-messages 5 --group-protocol consumer --verbose`: Java's `VerifiableConsumer` (4.3.1, from the broker image)
  ends with `{"timestamp":1795868824244,"name":"shutdown_complete"}` then
  `{"timestamp":1795868824245,"name":"shutdown_requested"}`; the JS tool ends with `shutdown_complete`. The ducktape
  service only logs `shutdown_requested`, so nothing breaks, but the README's "Where the JavaScript tool differs from
  Java's" does not name it, and the JS verifiable producer does run its hook's body after a normal end
  (`verifiable_producer.js:376-413`). (Python's tool and README have the same gap.)
- **Expected**: the tool prints `shutdown_requested` after a normal end, running the hook's body once as the producer
  tool does, or the README lists the difference.
- **Actual**: neither.
- **Resolution**: the tool runs its shutdown hook's body once, from the signal or from the end of run(), so a normal end prints shutdown_requested after shutdown_complete, as Java's; a test and the README say so; fix-up 20717a712 of 3a6472092.

## Issue 157-5: the two Semaphore jobs still describe a producer-only chaos run and soak
- **Commit**: `d6f9f93a1` (chaos) and `86bece133` (soak)
- **File**: `.semaphore/chaos-javascript.yml:2-11`; `.semaphore/soak-javascript.yml:2-12`
- **Severity**: Missing Requirement
- **Reference**: P8.md items 10 and 15 to 17 (the docs say what the targets now run)
- **Description**: `chaos-javascript.yml` is named "Chaos runs of the JavaScript producer" and says `make
  chaos-javascript` runs "`cargo xtask chaos` twice with the Node.js producer in its gRPC container and the Rust
  consumer"; since `d6f9f93a1` the target runs four times, the last two with the Rust producer and the Node.js
  consumer. `soak-javascript.yml` is named "Soak of the JavaScript producer" and describes the producer's soak client
  and its verdict; since `86bece133` the soak also consumes its topic and fails a missed record. The Actor's hand-off
  names the soak file; it does not name the chaos file.
- **Expected**: both names and comments say what the jobs run now.
- **Actual**: both describe the producer only.
- **Resolution**: Fixed in b9da1b87e: both pipelines' name: and header comments now say producer and consumer and describe the four chaos runs and the soak's consumer check; grep finds no reference to the old names.

## Issue 157-6: two comments still call the `__grpc_js` arm producer-only, and P8's overlap with the admin branch outgrows P8.md §5
- **Commit**: `8ba122a27` javascript: the consumer scenarios run on the JavaScript backend, as a seventh arm
- **File**: `rust/Makefile:200-203`; `javascript/Makefile:73`; `rust/tests/common/multilanguage_test_macro.rs:26-29`
- **Severity**: Missing Requirement
- **Reference**: P8.md item 7 (the comments that call the JavaScript arm producer-only are updated) and §5 (what each
  shared file leaves for the merge); decision 14
- **Description**: Two comments still say only the producer has a `__grpc_js` arm, which `8ba122a27` made false:
  `rust/Makefile:202`, "named `<case>__rust`, ... `<case>__grpc_c` and (producer only) `<case>__grpc_js`", in the
  section that names both `multilanguage_test!` and `multilanguage_consumer_test!`; and `javascript/Makefile:73`,
  "The gRPC server of the Rust multilanguage harness's `__grpc_js` producer arm". The admin branch
  (`origin/dev/javascript-admin-client`, `5398238e7`) rewrites both lines ("(producer and admin only)", "producer and
  admin arms"), and also the four lines of `multilanguage_test_macro.rs`'s module doc that `8ba122a27` rewrites. So
  the merge has these three spots beside what P8.md §5 lists: `javascript/Makefile` and `multilanguage_test_macro.rs`
  are not among its seven files, and its `rust/Makefile` entry names only "the paragraph naming the binding's
  clients, and the order of the blocks after Block 1".
- **Expected**: "(producer and consumer only)" and "producer and consumer arms" (a new commit: both lines are from the
  producer phase, `1a90a6c1b` and `a7bdeee11`), and the hand-off's merge list naming the three spots.
- **Actual**: both comments say producer only, and the list names none of the three.
- **Resolution**: Fixed in b9da1b87e: rust/Makefile says '(producer and consumer only)', javascript/Makefile names both __grpc_js arms, and cargo xtask chaos --help no longer marks javascript producer-only. javascript/package.json's description '(preview: producer only)' is left for the user.

## Issue 157-7: the soak's comment says SoakRecord.deserialize reads a record without a copy, and it copies
- **Commit**: `86bece133` javascript: the soak consumes its own topic beside its producer
- **File**: `javascript/verifiable_clients/soak/soakclient.js:354-355`; `SoakRecord.deserialize` at `:178-186`
- **Severity**: Design Flaw
- **Reference**: P8.md item 15; the Critic's review notes (round 1), filed by the Manager
- **Description**: The comment says a record's value "is a Buffer over the fetched bytes, which
  SoakRecord.deserialize reads without a copy of its own". `deserialize` runs `Buffer.from(bytes)`, which copies a
  Buffer, then `toString('latin1')`, a second copy. Python's parse copies too, so the copies are not the problem;
  the comment's claim is.
- **Expected**: the comment says what the code does (or the code reads the Buffer without the first copy, and the
  comment says so). A fix-up of `86bece133` if it changes only lines that commit introduced.
- **Actual**: the comment claims no copy.
- **Resolution**: the comment now says SoakRecord.deserialize copies to parse, as Python's parse does; fix-up 602c80677 of 86bece133.

## Issue 157-8: service.yml still describes the two scheduled tasks as the producer-only chaos runs and soak
- **Commit**: none in the range: both lines are from `a7bdeee11` (javascript: npm packaging, CI and release);
  `d6f9f93a1` (chaos) and `86bece133` (soak) made them stale, and `b9da1b87e` fixed the pipelines' own names and
  comments but not these
- **File**: `service.yml:108` (the `chaos-javascript` task), `service.yml:113` (the `soak-javascript` task)
- **Severity**: Missing Requirement
- **Reference**: issue 157-5 (Expected: "both names and comments say what the jobs run now"); P8.md items 10 and 15
  to 17; `rust/Makefile:385-391` (`chaos-javascript`); `javascript/Makefile:346-382` (`soak`);
  `javascript/verifiable_clients/soak/soak_check.js:225`
- **Description**: Semaphore shows each scheduled Task with its `description` from `service.yml`. The chaos task's
  says it runs the harness "with the Node.js producer in its gRPC container and the Rust consumer on a three-broker
  cluster, twice (make chaos-javascript)". Since `d6f9f93a1` the target runs `cargo xtask chaos` four times, the
  last two with the Rust producer and the Node.js consumer, as `.semaphore/chaos-javascript.yml`'s header now says.
  The soak task's says it runs "the Node.js producer's soak client" and fails on memory growth, descriptors or
  threads, "or a delivery callback that did not run exactly once". Since `86bece133` the soak client also consumes
  its topic and `soak_check.js` fails a missed record, as `.semaphore/soak-javascript.yml` and `javascript/Makefile`
  now say. 157-5 named only the two pipeline files, so its fix left these two lines. The admin branch
  (`origin/dev/javascript-admin-client`) has both lines unchanged, so fixing them here adds no merge spot.
- **Expected**: both descriptions say what the tasks run now: the four chaos runs (the Node.js producer with the Rust
  consumer, then the Rust producer with the Node.js consumer, each under leader movement and then an unclean roll),
  and the soak's consumer with its missed-record check. A new commit, as both lines are from `a7bdeee11`.
- **Actual**: both describe the producer only, and the chaos one says "twice".
- **Resolution**: Fixed in 51f642899: service.yml's chaos-javascript description now names the four runs (Node.js producer with Rust consumer, then Rust producer with Node.js consumer, leader movement then unclean roll) and soak-javascript's the consumer and its missed-record check; YAML still parses. The same commit changes javascript/package.json's description to '(preview: producer and consumer)' at the user's request.

## Issue 157-9: the verifiable producer's "shuts down cleanly on SIGTERM" test signals while a send is in flight, and fails about a third of its runs
- **Commit**: none in the range: the producer-phase test (`2d423a0b7`), found while running the verifiable-clients
  project to confirm the fixes. It fails the same way on a snapshot of `86bece133`, so the fix round did not cause it.
- **File**: `javascript/verifiable_clients/test/verifiable_producer.test.js:641-666`, the signal at `:649-650` and
  the assertion at `:654`
- **Severity**: Test Gap
- **Reference**: `python/verifiable_clients/test/test_verifiable_producer.py`
  `test_script_shuts_down_cleanly_on_sigterm`; `javascript/verifiable_clients/throughput_throttler.js`
  `shouldThrottle`; the next test in the same file, "SIGTERM releases a blocked send"
- **Description**: The test sends SIGTERM after the first `producer_send_error`, on the comment's premise that the
  loop is then parked in `throttle()`. It is not: `shouldThrottle(0, sendStartMs)` is false for the first send,
  whose start is the throttler's start, so the loop starts a second send, which waits up to `max.block.ms` (200)
  for metadata, and the loop parks only after that send fails (`shouldThrottle(1, ...)`). So the signal usually
  lands during the second send. The hook closes the producer, that send fails with "Producer closed while send in
  progress", and the loop prints its `producer_send_error` before or after the hook's `shutdown_complete`. The
  test requires the last two lines to be `shutdown_complete, tool_data`. A copy of the test that prints the lines,
  12 runs under Jest: 8 printed `producer_send_error, shutdown_complete, tool_data` and passed, 4 printed
  `shutdown_complete, producer_send_error, tool_data` and failed. The unmodified test, under `jest --selectProjects
  verifiable-clients`: 5 of 18, 4 of 10 and 2 of 10 runs failed on the fix round's snapshot, and 5 of 10 on the
  `86bece133` snapshot. The order is a race in Java's tool too: the main thread prints its failed send while the
  hook thread prints `ShutdownComplete` after `close()` returns. The next test in the file already accepts either
  order for a blocked send. Python's version of this test waits for two `producer_send_error` lines before
  signalling, so its loop is parked with no send in flight, and asserts exactly `shutdown_complete, tool_data`.
- **Expected**: the test signals once the loop is parked, after the second `producer_send_error`, as Python's does,
  and its comment says why. Otherwise it accepts the in-flight send's failure on either side of
  `shutdown_complete`. A new commit, as the test is from `2d423a0b7`.
- **Actual**: the test asserts one order of a race and fails intermittently under `make test-verifiable-clients`.
- **Resolution**: Fixed in 19497b24e: the test signals after the second producer_send_error, once the loop is parked (shouldThrottle(1, ...)), as Python's does; the comment says why, and it asserts exactly shutdown_complete, tool_data with 2 sent, 0 acked. The verifiable-clients project passed 12 of 12 runs in a loop (219/219 each).

## Issue 157-10: the commitAsync test's comment says close(0)'s race is "in Java's client as here", and the core never takes its second branch
- **Commit**: `34298506f` javascript: the commitAsync test makes the offsets commit the last before close(0)
- **File**: `javascript/test/unit/consumer/kafka_consumer.test.js`, the comment above the `close(0)` call in
  "commitAsync: its three forms, a null callback, and their errors"
- **Severity**: Test Gap
- **Reference**: the Critic's round-2 runs (`…/scratchpad/c157/java/Round2.java`, `probe_round2.js`,
  `core_main_nodelay.out`, `core_main_delay200.out`), filed by the Manager; I reran both sides
- **Description**: The comment says which of the two outcomes comes first "is a race, in Java's client as here".
  Java's client gives both: with the offsets commit last and `close(0)`, it returned 3 of 30 runs with no pause and
  25 of 30 after a 200 ms pause before the close (the Critic), and 1 of 15 and 8 of 15 in my reruns. The core gave
  the timeout in all 30 runs of each case (the Critic), and in 10 of 10 after a 200 ms pause (my rerun); with 5 ms
  left its close resolves as Java's does. So the test's second branch is one the core never takes at zero time, and
  "as here" overstates the parity. Why the core never wins the race at zero is not established, and the difference
  goes to the user with the core's other async-commit question.
- **Expected**: the comment says what was seen: Java's client gives both outcomes, the core has given only the
  timeout at zero time left, and the next test pins the other outcome with time left. No claim about the cause. A
  fix-up of `34298506f`, whose lines these are.
- **Actual**: the comment claims the same race in both.
- **Resolution**: Fixed in 8926a7e1e (fix-up of 34298506f): the comment now says Java's client has given both outcomes, the core only the timeout with no time left, and the test before pins the other outcome with time left; no cause claimed, assertions unchanged.

## Issue 157-11: the SIGTERM test's comment and its commit message give the wrong reason the first send doesn't park
- **Commit**: `19497b24e` javascript: the verifiable producer's SIGTERM test signals once the loop is parked
- **File**: `javascript/verifiable_clients/test/verifiable_producer.test.js`, the comment at the top of "the script
  shuts down cleanly on SIGTERM"; the commit message of `19497b24e`
- **Severity**: Test Gap
- **Reference**: `javascript/verifiable_clients/throughput_throttler.js` `ThroughputThrottler#shouldThrottle`; the
  Critic's round-3 note (not filed; the wording came from 157-9's text), filed by the Manager
- **Description**: The comment says the first send doesn't park the loop because "its start is the throttler's
  start, so shouldThrottle(0, ...) is false", and the commit message says the same ("whose start is the throttler's
  start"). `shouldThrottle` returns `elapsedSec > 0 && amountSoFar / elapsedSec > targetThroughput`: with nothing
  sent yet, `0 / elapsed` never exceeds a target of 0, however late the first send starts. The second call parks
  because one record has been counted and time has passed, its send having waited `max.block.ms`. The test itself
  is right.
- **Expected**: the comment and the message give that reason. The comment in a fix-up of `19497b24e`, whose lines
  these are; the message in a reword fix-up (`git commit --fixup=reword:19497b24e`, no line starting with `#`),
  so the squashed history carries the right reason.
- **Actual**: both name the send's start time as the reason.
- **Resolution**: Fixed in efbc3b945 (fix-up of 19497b24e: the comment now says shouldThrottle(0, ...) is 0 / elapsed, never above a target of 0, and the second call parks because one record is counted and time has passed; assertions unchanged) and 2a857392f (amend! reword of 19497b24e giving the same reason in the message).
