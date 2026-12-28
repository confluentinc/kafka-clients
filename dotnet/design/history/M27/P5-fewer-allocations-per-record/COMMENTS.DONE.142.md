# COMMENTS.DONE.142 — M27/P5

## 142-1 (Low, hot path): the D1 (a) guard scans every record's topic on the core I/O thread

- **File**: RMM:37 calls `HasSurrogate(recordTopic)` (RMM:56-67, a `foreach` over the string) for every completion,
  through `DeliveryState.CopyOutcome` (`DeliveryState.cs:502`). That runs on the core's I/O task for every acknowledged
  record.
- **Severity**: Low. It costs CPU only: no allocation, no behaviour change. The plan's §4.4 sketch has the same loop, so
  the Actor followed the approved plan. The brief asked for no per-record scan where one is avoidable, and this one is.
- **Measured** (net10.0, Release, Apple arm64, 43-character topic, 50 M iterations, the method's own code):
  - the `HasSurrogate` loop: **10.6 ns** per record;
  - `value.AsSpan().ContainsAnyInRange('\uD800', '\uDFFF')`, which is vectorized: **2.7 ns**;
  - for scale, the old NUL scan plus `Encoding.UTF8.GetString`, without its P/Invoke and without the 112 B it allocated:
    18 ns.

  At the plan's 430–500k records/s the loop takes about 5 ms/s of the I/O task. The cost grows with the topic's length:
  a 249-character topic costs about 6× as much.
- **Failure scenario**: none functional. The I/O task spends about 60% of the CPU the old decode spent (not counting the
  decode's P/Invoke and GC), on the thread the stage exists to unload.
- **Suggested fix** (optional, either one):
  1. A per-producer memo with no allocation. The `DeliveryReporter` keeps the last topic found to have no surrogate, in a
     `string?` field written with `Volatile.Write`. A record whose `_topic` is that same reference skips the scan: one
     reference compare. Otherwise it scans and, when the topic has no surrogate, stores it. The field only ever holds a
     topic already checked, so a race between threads costs at most one extra scan and never gives a wrong answer. It
     works on all three TFMs.
  2. Smaller: under `#if NET8_0_OR_GREATER`, use `ContainsAnyInRange` in `HasSurrogate`. The netstandard2.0 build, which
     .NET 8 and 9 applications load, keeps the loop.

  Either way `ProducerMetadataTopicTests` and `PublicProducerSendStringTests.Send_ATopicAndHeaderKeyWithAnUnpairedSurrogate_IsSent`
  pin the behaviour (mutations M2 and M3 below).

**Resolved** (fixup of `5fdaa9ccd`): `DeliveryReporter.TopicHasSurrogate` keeps a per-producer memo of the last topic found without a surrogate (one `Volatile` string field, compared by reference), so a run of records on one topic string scans it once; a surrogate topic still reads the core's copy ("t?u"), pinned by two new `ProducerMetadataTopicTests`.

## Deliberate breakages (copied verbatim from Critic 142's `COMMENTS.142.md`)

### First pass, at `807554d8a`: each new test fails when its change breaks

| # | Mutation | Caught by |
|---|---|---|
| M1 | no pulse in `Complete`/`Fail` | all 20 `KafkaFutureSleepingGetTests` cases (each `Get` never wakes) |
| M2 | guard dropped: always `recordTopic` | `PublicProducerSendStringTests.Send_ATopicAndHeaderKeyWithAnUnpairedSurrogate_IsSent`, both mocks (2 cases) |
| M3 | always read the core's topic | all 6 reference-check cases of `ProducerMetadataTopicTests`, both `PublicProducerDeliveryAllocationBudgetTests`, the refused-send budget (9 cases) |
| M4 | closure made at method start again | the refused-send budget |
| M5 | `Headers()` returns a new instance each call | 8 `PublicProducerRecordLazyHeadersTests` cases |
| M6 | object made after `SentWithNone` is writable | 5 lazy-headers cases: "read-only after the send" on `KafkaProducer` and both `AsyncKafkaProducer` paths, equality/text, `Serialize` without a headers form |
| M7 | constructor always makes the headers object | the 72 B size test (104 B measured), 2 lazy-headers tests, the marker test, 4 send budgets (8 cases) |
| M8 | mocks seal too | `MockProducer_` and `AsyncMockProducer_LeavesTheHeadersWritable`, the mock `Serialize` test (3 cases) |
| M9 | seal before the serializers (sync `Serialize` only) | the sync throwing-serializer test, the sync header-adding serializer test, `PublicUserHeaderTests` ×2, `KafkaProducer_SerializerFailure_LeavesTheHeadersWritable` (5 cases) |
| M10 | `SealHeaders` writes the marker without CAS | `SealRacingTheFirstHeadersRead_AlwaysEndsWithOneReadOnlyInstance` |
| M11 | no seal at all | 7 lazy-headers cases, 4 `PublicProducerSendHeadersTests` (11 cases) |

### Fix round, at `a7b2cfa83`: the memo's tests catch what they claim

| # | Mutation | Caught by |
|---|---|---|
| F1 | store the topic before checking it, so surrogate topics are memoized | `TheCleanTopicMemo_IsPerProducer_AndNeverHoldsASurrogateTopic` (and the probe: wrong answers) |
| F2 | never store (scan every record again) | `TheCleanTopicMemo_IsPerProducer_AndNeverHoldsASurrogateTopic` |
| F3 | a hit answers "surrogate" | `MockProducer_ATopicWithALoneSurrogate_ReadsTheCoresCopy_AfterACleanTopicWasMemoized` (and the probe) |
| F4 | the field made `static` | `TheCleanTopicMemo_IsPerProducer_AndNeverHoldsASurrogateTopic` (its reflection finds no instance field) |
| F6 | the answer forced to "no surrogate" (the old M2) | the new end-to-end test and `Send_ATopicAndHeaderKeyWithAnUnpairedSurrogate_IsSent` on both mocks (3 cases) |
| F7 | the answer forced to "surrogate" (the old M3) | 7 reference-check cases of `ProducerMetadataTopicTests`, both mock-completion budgets, the refused-send budget (10 cases) |
| F5 | an ordinal value compare instead of the reference compare | nothing, as expected: the answers are the same, so this is not a defect |

## Docs round (Critic 142, on the uncommitted rule, comment and STATUS drafts)

142-D1 to D7 are resolved in the docs commit (the rule, doc and comment texts and the STATUS entry), not a fixup: the drafts were never committed. 142-D8 concerned the review draft, outside the tree.

### 142-D1 (Medium): `dotnet/soak/README.md:336-338` still gave Stage 4's budgets (544 B and 480 B)

**Resolved:** "520 B per send on the mock producer with two such serializers, against 456 B with two built-ins", read
from `PublicProducerSendAllocationBudgetTests.cs:62` (`AwaitedPathPerSendBudgetBytes = 520`) and `:57`
(`FastPathPerSendBudgetBytes = 456`); the wrap is unchanged. The STATUS **Commits** bullet now names `soak/README.md`
and the three code comments.

### 142-D2 (Low): FM §A3's "every `RecordMetadata`" missed the failed batch's placeholder

**Resolved:** the paragraph also cites `internals/record_accumulator.rs:1400` (the batch's topic-partition from the
record's topic) and `producer_batch.rs:554-556` (the placeholder of a record failed after the append), checked at
`50c497618`, and now reads "so for a topic without a surrogate `RecordMetadataMarshal.CopyOut` reads no
`RecordMetadata_topic` and decodes nothing", which no longer clashes with the next sentence.

### 142-D3 (Low): FM pinned the Rust lines at `a7b2cfa83`, a hash the squash removes

**Resolved:** "at `50c497618`"; `git diff --quiet 50c497618 a7b2cfa83 -- rust` exits 0, so every cited line is the
same there. The STATUS bullet reads "**Commits** (the hashes of the unsquashed branch)".

### 142-D4 (Low): the pulse condition is "a blocking `Get` has slept on it"

**Resolved:** CL §4 **Futures**: "A completion pulses the future object only if a blocking `Get` has slept on it, so user
code doing its own `Monitor.Wait` on a future may not be woken by the completion (M27/P5)." STATUS item (4) says the
same, ending "may no longer be woken by the completion". The `FutureState._waitedOn` comment: "…pulses only a future a
thread has slept on".

### 142-D5 (Low): FM §A6's "(its topic is the record's own, §A3)" was unconditional

**Resolved:** "(its topic is the record's own unless the topic holds a surrogate, §A3)", the paragraph re-wrapped at 100
columns.

### 142-D6 (Low): the STATUS "Not run" list left out two test projects of the gate

**Resolved:** it now names `Confluent.Kafka.Analyzers.UnitTests` and `VerifiableClients.Tests` beside soak, the gRPC
arms, the admin examples and the p99 perf stage.

### 142-D7 (Low): the reviewer's name and the cited files in the STATUS **Review** bullet

**Resolved:** "Critic 142"; this file moved from `dotnet/` into the phase folder and is cited there, as earlier phases
archive theirs; its 142-1 resolution now says "a run of records on one topic string scans it once"; the **Review**
bullet records this docs round.

### 142-D8 (Low): three errors in REVIEW §5 Option B (the owner's choice, not in the tree)

**Resolved** in the Actor's review document: P3 lists `908a0f707` (+ fixup `94279dd53`) and `0afe78456` (+ fixup
`2a878e823`); P2 is DONE 2026-12-26; P4's decisions are D1 (a), D2 (a), D3, D4 (a); the "(unverified)" markers are
replaced by the review outcomes Critic 142 checked.
