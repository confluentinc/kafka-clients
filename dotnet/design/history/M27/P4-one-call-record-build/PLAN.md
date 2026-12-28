# M27 Stage 4 — the .NET producers build each record with one native call

Status: agreed 2026-12-26 (production change). Actor and Critic number: N=141. Decisions (§13): D1 (a), three
shapes, the OptionsBuilder only for a record with headers and a timestamp; D2 (a), keep the change if the runs show a
gain, decided on the measurement report before the rule texts are drafted; D3, both test edits approved; D4 (a), the
headers paths covered by unit and broker tests only.

Branch `dev_prashah_m27_dotnet_perf`, on top of Stage 3 (tip `f03996dbf`). Reference: `e8adf5965` on
`dev_prashah_dotnet_sync_callback_experiment` ("EXPERIMENT: .NET producers build a record with one constructor call").
It applies to this tip (§5), but this plan re-derives the change: it fixes the defects of §6 and lists the rule and test
changes the reference left out.

Abbreviations: `PSM` = `dotnet/src/Confluent.Kafka/Internal/Interop/ProducerSendMarshal.cs`, `NM` =
`…/Internal/Interop/NativeMethods.cs`, `PRB` = `dotnet/tests/Confluent.Kafka.UnitTests/Interop/ProducerRecordBuildTests.cs`,
`BH` = `rust/target/include/confluent_kafka_bindings.h` (generated 2026-12-22, after the last commit touching `rust/src`,
`c4a7b16ac` of 2026-12-14; §14), `FPR` = `rust/src/ffi/producer/producer_record.rs`, `CPR` =
`rust/src/producer/producer_record.rs`, `MOD` = `rust/src/ffi/producer/mod.rs`, `CL` = `dotnet/CLAUDE.md`, `FM` =
`dotnet/.claude/rules/ffi-marshalling.md`. Line numbers are at `f03996dbf`.

## 1. In one paragraph

Today every record the four producers send is built through the record OptionsBuilder: ten native calls before the
send, and on the Rust side five heap allocations (six on the async send), two (three) of them copies of the topic
name. The C ABI also has ordinary constructors. This stage builds a record without headers with one call,
`kafka_producer_ProducerRecord_with_partition_timestamp_key`, and a record with headers but no timestamp with
`kafka_producer_ProducerRecord_with_partition_key_headers` after the headers block. Only a record with headers **and** a
timestamp keeps the OptionsBuilder, since no constructor takes both. The constructors reuse the topic name the core
keeps for the calling thread, so the name is not copied per record. Nothing changes for the caller: same checks, same
errors, same pins, same record.

## 2. Today's build and the new one

### 2.1 What happens per record today

```
caller thread (Send / SendWithHandOver)                         core (FPR)
───────────────────────────────────────                         ──────────
ProducerRecord ctor already checked topic, timestamp, partition
RejectAlteredStrings: NUL in topic/header key, null header key
pin key and value (fixed / SendPins), build kafka_Bytes_t
BuildRecord (PSM:211-251)
  1 ProducerRecordOptionsBuilder_new_err ─────────────────────► Box<Option<Builder>>          (FPR:771)
  2 …_set_topic_err  (topic on the stack, PSM:318-331) ───────► topic copied to a String #1   (FPR:796)
  3 …_set_partition_err   4 …_set_timestamp_err  (-1 = null)
  5 …_set_key_err         6 …_set_value_err      (NULL = absent)
    [n headers: RecordHeaders_new_err, __as_Headers_err, Headers_add_with_key_value × n, set_headers_err]
  7 …_build ──────────────────────────────────────────────────► Box<Options>                  (FPR:949)
  8 ProducerRecord_with_options ──────────────────────────────► options cloned: String #2     (FPR:521)
                                                                Box<ProducerRecordInner>      (FPR:126-127)
  9 …OptionsBuilder_destroy_err   10 …Options_destroy_err   [RecordHeaders_destroy_err]
ProducerRecord__set_opaque_err (real producer) / Callback_new_async_err (mock)   (PSM:76-98, 141-161)
send_with_callback (blocking): reads the record in place        (MOD:2687-2689, 2737-2743)
send_with_callback_cb (async): clones the record: String #3     (MOD:2894; queued: MOD:2883, 2927)
ProducerRecord_destroy_err (PSM:100-103, 163-166), KafkaFuture_destroy_err (DeliveryState.cs:179-189)
```

### 2.2 Per record after the change

```
no headers                         headers, no timestamp                    headers and timestamp
──────────                         ─────────────────────                    ─────────────────────
with_partition_timestamp_key       RecordHeaders_new_err                    unchanged (2.1)
  (topic, partition, timestamp,    __as_Headers_err
   key, value)                     Headers_add_with_key_value × n
                                   with_partition_key_headers
                                     (topic, partition, key, value, headers)
                                   RecordHeaders_destroy_err
then, as today: set_opaque / Callback_new_async, send, ProducerRecord_destroy, KafkaFuture_destroy
```

### 2.3 Native calls per record (counted from the code)

| Record | Build today | Build after | Whole send today | Whole send after |
|---|---|---|---|---|
| no headers | 10 | 1 | 14 | 5 |
| n headers, no timestamp | 14 + n | 4 + n | 18 + n | 8 + n |
| n headers and a timestamp | 14 + n | 14 + n | 18 + n | 18 + n |

"Whole send" adds the opaque (or the mock's `Callback_new_async`), the send, the record's destroy and the future's
destroy. The reference's message says "eight native calls to one": it counts the eight calls that build and leaves out
the builder's and the options' destroys (PSM:236, PSM:249). Stage 3's plan already counted 14 per send.

### 2.4 Copied or borrowed (unchanged except the topic)

| Field | Today | After |
|---|---|---|
| key, value | borrowed: the record keeps the `kafka_Bytes_t *` (FPR:20-26; BH:60207, BH:60253); pinned for the blocking call, or until the async hand-over (PSM:49-110, 132) | same |
| headers | key and value copied once by `Headers_add_with_key_value` (FM:741-743; ledger 301); the record shares that list (an `Arc`, `rust/src/common/header/internals/record_headers.rs:36-42`) | same; the constructor shares it (FPR:420) |
| topic | managed UTF-8 on the stack up to 1024 bytes, else pinned (PSM:318-331); the core copies it into a `String` twice, three times on the async send (2.1) | same managed buffer; the core reuses the `Arc<str>` it kept for the last record built on this thread (`LAST_TOPIC`, FPR:85-117), copying only when the name differs; a send's clone of the record copies no string (CPR:499-516) |

A valid topic always fits the stack: at most 249 characters (`rust/src/common/internals/topic.rs:44`), so at most
(249 + 1) × 3 + 1 = 751 bytes against the 1024-byte bound (PSM:33, 320).

### 2.5 Checks before the build (unchanged, same messages)

- `ProducerRecord`'s constructor, which every other constructor calls (`dotnet/src/Confluent.Kafka/Producer/ProducerRecord.cs:124-181`):
  `IllegalArgumentException` "Topic cannot be null." (:80), then "Invalid timestamp: {t}. Timestamp should always be
  non-negative or null." (:82-89), then "Invalid partition: {p}. Partition number should always be non-negative or
  null." (:91-98). The fields are `readonly` (:38-40) and the send's carrier is built only from them
  (`Internal/SerializedProducerRecord.cs:80-86`, `:107-113`), so -1 only ever means Java's `null`.
- `RejectAlteredStrings` (PSM:182-195): a NUL in the topic or a header key → `ArgumentException`
  (`Internal/Interop/NativeStrings.cs:35-40`); a null header key → `IllegalArgumentException` "Invalid null header key
  found in headers" (PSM:37, 199-209), checked again at the build (PSM:337).

## 3. The C constructors (BH)

All six are in BH under the names a binding imports (root `CLAUDE.md:117`; FM:92-95):

| BH name | Line | Parameters | Errors |
|---|---|---|---|
| `kafka_producer_ProducerRecord_new_err` | 60095 | topic, value, out_err | `_err` twin (no error of its own) |
| `kafka_producer_ProducerRecord_with_key_err` | 60125 | topic, key, value, out_err | `_err` twin |
| `kafka_producer_ProducerRecord_with_partition_key` | 60167 | topic, `int32_t` partition, key, value, out_err | fallible: own name |
| `kafka_producer_ProducerRecord_with_partition_key_headers` | 60211 | topic, `int32_t` partition, key, value, `const RecordHeaders_t *headers`, out_err | fallible |
| `kafka_producer_ProducerRecord_with_partition_timestamp_key` | 60257 | topic, `int32_t` partition, `int64_t` timestamp, key, value, out_err | fallible |
| `kafka_producer_ProducerRecord_with_options` | 60286 | options, out_err | fallible (used today) |

Each copies the topic during the call ("`topic` must be a NUL-terminated string"), keeps `key` and `value` as the
caller's (BH:60207, BH:60253), copies the headers ("the headers are copied", BH:60175; "`headers` a live handle",
BH:60203), and reads a negative partition or timestamp as Java's `null` (BH:60175-60176, BH:60220-60221). `NULL`
`key` / `value` is Java's `null` (FPR:199-201). A `NULL` topic stores `LocalIllegalArgumentError` "Topic cannot be
null." in `out_err` (FPR:100-103; a fallible function reports a panic there, `rust/ffi-macros/src/lib.rs:80`).

**No constructor takes headers and a timestamp.** That is Java's six-parameter constructor, which root `CLAUDE.md:58`
turns into `ProducerRecordOptions` ("more than three parameters in the method name"); the core says so at
CPR:270-277 and has `with_options` as its only form. So such a record has three ways to go:
(a) keep the OptionsBuilder for it (the reference); (b) use the OptionsBuilder for every record with headers;
(c) a Rust core change with a flat entry point, which the naming rule forbids (a Mode B core task, `CL` §6.3). §13 D1.

## 4. The core side: constructors against the OptionsBuilder

**One validation.** Every Rust constructor builds a `ProducerRecordOptions` and calls `ProducerRecord::with_options`
(CPR:320-372), which alone checks the timestamp, then the partition (CPR:278-292). The C constructors and the C
OptionsBuilder map a negative value to `None` the same way (`optional_partition`, `optional_timestamp`, FPR:207-213,
used by both).

**Errors, path by path:**

| Condition | OptionsBuilder path | Constructor path | Reachable from .NET? |
|---|---|---|---|
| `NULL` topic | "Topic cannot be null." (FPR:796) | the same error and text (FPR:100-103) | no: refused at `ProducerRecord.cs:80` |
| negative partition / timestamp | read as `null` (FPR:207-213) | the same | no: refused at `ProducerRecord.cs:82-98` |
| topic or value never set | `build`: "…mandatory parameter `topic` was not set" (CPR:232-245) | cannot happen (positional) | no: the binding always sets both (PSM:261-290) |
| `NULL` headers | no headers (FPR:913) | -32 "headers must not be null" (`record_headers_ref` → `require_ref`, `record_headers.rs:232-242`) | no: called only with a live handle (§7) |
| invalid UTF-8 | replaced (`ffi/precondition.rs:105`) | replaced (FPR:113) | no: the binding writes valid UTF-8 (`Utf8Marshal.cs:84-87`) |
| a Rust panic | -4 "Rust panic caught at the FFI boundary in <fn>" (`ffi/common.rs:194-208`) | the same, naming the constructor | only on a core bug |

So nothing a caller can see changes, messages included.

**Allocations on the Rust side**, read from the code (not measured), per record whose topic equals the thread's last:

| Send | OptionsBuilder | Constructor |
|---|---|---|
| blocking (`KafkaProducer`, `MockProducer`) | 5: builder box, topic `String`, options box, the options' clone's topic `String`, record box | 1: record box |
| async (`AsyncKafkaProducer`, `AsyncMockProducer`) | 6: the same plus the record clone's topic `String` (MOD:2894) | 1: the clone bumps an `Arc` |

The core's own test pins the sharing (`records_built_on_one_thread_share_their_topic`, FPR:1054-1085). The cache is
one `Arc<str>` per OS thread (FPR:85-90), freed when the thread ends. This is root `CLAUDE.md:287` ("topic names:
prefer `Arc<str>`") reached from .NET.

## 5. How it lands on our tip

- Stage 3 changed only PSM's class summary and the bodies of `Send` / `SendWithHandOver` (the opaque, `Sending` /
  `Unsending`, PSM:24-30, 76-98, 141-176); `git diff e8adf5965^ f03996dbf` shows no change in `BuildRecord` and below
  (PSM:211-405), so the reference touches code Stage 3 left alone.
- `git show e8adf5965 | git apply --check -v` on this tip: every hunk applies, PSM with a 15-line offset.
- The build still returns a record before the opaque is set (PSM:64-86, 133-151), so the synchronous callback, the
  ticket and the in-send marker are unaffected.
- The mocks go through the same `BuildRecord` (PSM:76-81, 141-146), so they take the new paths too.

## 6. Defects of the reference (fixed here)

Found by reading it against this tip; nothing was built or run (§14).

1. **The P/Invoke count test fails.** The reference adds two imports, so the library has 1033;
   `NativeMethodsPrelinkTests.TheSweepFindsEveryDllImport` expects 1031
   (`dotnet/tests/Confluent.Kafka.UnitTests/Interop/NativeMethodsPrelinkTests.cs:32`, :65-73). The reference did not
   edit it (at its parent the test already failed, expecting 1027: Stage 3 PLAN:522). Fix: 1033 (§9, needs your approval).
2. **An existing test is rewritten** where a new one does. The reference turns
   `BuildRecord_WithHeaders_ReadsBackEveryFieldAndEachHeaderInOrder` (PRB:44-83) into a theory over the timestamp. Kept
   as it is, that test now covers the OptionsBuilder path (headers and timestamp 42); a new test covers headers
   without a timestamp. Its `[InlineData(null)]` meaning "a 400-character topic" is also unclear, and the long topic is
   tested on one path only. Fix: §9's new tests, no rewrite.
3. **Stale summary.** PSM:24-30 still says every record is built "through the record OptionsBuilder". Fix: describe
   the three shapes. Same for PRB's class summary (PRB:30-34), a test-file edit (§9).
4. **The entry point is chosen from a pointer value.** The reference's `Construct` calls the headers constructor when
   `headers != IntPtr.Zero`. Correct today, since a successful headers block always gives a handle, but the record's
   shape should decide, not a handle value. Fix: an explicit `withHeaders` flag (§7).
5. **Duplicated topic marshalling.** The reference's `NewRecord` copies `SetTopic`'s stack-or-pin code (PSM:318-331).
   Fix: one capacity helper used by both, and by `AddHeader`'s key (PSM:345).
6. **No rule, doc or ledger change.** By design for an experiment; here §8.

Checked and found right: the two signatures match BH in type and order (`IntPtr` for `const char *` and the pointers,
`int` for `int32_t`, `long` for `int64_t`, `ref IntPtr outErr` for `kafka_common_Error_t **`, FM:73, FM:93); both
are fallible functions, so their own names are imported and no `_err` twin exists
(`NoDllImport_NamesAPlainFunctionThatHasAnErrTwin`, `NativeAbiConformanceTests.cs:102-115`); the headers handle is
destroyed once, in a `finally`, after the constructor; the pinned topic is disposed after the call; nothing is
returned that the caller does not already destroy; no shared managed state, so nothing new for thread safety; no new
copy of key or value bytes.

## 7. The code (sketch)

`NM`, beside `ProducerRecordWithOptions` (NM:1078-1079):

```csharp
[DllImport(DllName, EntryPoint = "kafka_producer_ProducerRecord_with_partition_timestamp_key", CallingConvention = CallingConvention.Cdecl)]
internal static extern IntPtr ProducerRecordWithPartitionTimestampKey(
    IntPtr topic, int partition, long timestamp, IntPtr key, IntPtr value, ref IntPtr outErr);

[DllImport(DllName, EntryPoint = "kafka_producer_ProducerRecord_with_partition_key_headers", CallingConvention = CallingConvention.Cdecl)]
internal static extern IntPtr ProducerRecordWithPartitionKeyHeaders(
    IntPtr topic, int partition, IntPtr key, IntPtr value, IntPtr headers, ref IntPtr outErr);
```

`PSM`:

```csharp
// A record without headers, or with headers and no timestamp, is built by one constructor call; one with both goes
// through the OptionsBuilder, as the C ABI has no constructor that takes headers and a timestamp.
internal static IntPtr BuildRecord(in SerializedProducerRecord record, IntPtr key, IntPtr value, ref IntPtr outErr)
{
    List<IHeader>? entries = record.Headers?.Entries;
    if (entries is null || entries.Count == 0)
    {
        return Construct(false, record.Topic, record.Partition ?? -1, record.Timestamp ?? -1, key, value, IntPtr.Zero, ref outErr);
    }

    if (record.Timestamp is not null)
    {
        return BuildRecordWithOptions(in record, key, value, ref outErr);   // today's BuildRecord, renamed
    }

    IntPtr headers = IntPtr.Zero;
    try
    {
        return BuildHeaders(entries, ref headers, ref outErr)              // today's header block, split out of SetFields
            ? Construct(true, record.Topic, record.Partition ?? -1, -1, key, value, headers, ref outErr)
            : IntPtr.Zero;
    }
    finally
    {
        if (headers != IntPtr.Zero)
        {
            DestroyHeaders(headers);                                       // the record keeps its own share
        }
    }
}

// The topic as NUL-terminated UTF-8 for the call only, as SetTopic: on the stack up to MaxStackStringBytes, else pinned.
private static IntPtr Construct(
    bool withHeaders, string topic, int partition, long timestamp, IntPtr key, IntPtr value, IntPtr headers, ref IntPtr outErr)
{
    int capacity = Utf8Capacity(topic);
    if (capacity <= MaxStackStringBytes)
    {
        byte* buffer = stackalloc byte[capacity];
        WriteUtf8(topic, buffer, capacity);
        return Call(withHeaders, (IntPtr)buffer, partition, timestamp, key, value, headers, ref outErr);
    }

    using Utf8Marshal.PinnedUtf8String pinned = Utf8Marshal.Pin(topic);
    return Call(withHeaders, pinned.Pointer, partition, timestamp, key, value, headers, ref outErr);
}

private static IntPtr Call(
    bool withHeaders, IntPtr topic, int partition, long timestamp, IntPtr key, IntPtr value, IntPtr headers, ref IntPtr outErr) =>
    withHeaders
        ? NativeMethods.ProducerRecordWithPartitionKeyHeaders(topic, partition, key, value, headers, ref outErr)
        : NativeMethods.ProducerRecordWithPartitionTimestampKey(topic, partition, timestamp, key, value, ref outErr);

private static int Utf8Capacity(string value) => Utf8Marshal.QuestionMarkUtf8.GetMaxByteCount(value.Length) + 1;
```

`BuildRecordWithOptions` becomes `internal` for the parity test (§9). Nothing else changes: `Send`,
`SendWithHandOver`, the pins, the opaque and the error paths stay as they are.

## 8. Rules this departs from

The change departs from a recorded decision, so the rules must describe it. As in Stage 3: the Actor drafts the new
texts in the last step, after the local performance runs; you approve the wording; then they are committed.

- **Ledger row 300.** No ledger file was found in the repository (`find . -iname '*ledger*'` matches only Kafka and
  Rust sources); the row's text is decision D24 of `dotnet/design/history/M21/P2-producer-headers/PLAN.md:66`: "the
  OptionsBuilder for **every** record, as Python's `producer_record_to_c` … `ProducerRecord_with_partition_timestamp_key`
  is no longer used … The per-send P/Invoke count goes from 2 (build, destroy) to 11 without headers … Pranav's
  no-header A/B (ledger 29) gates it." Your ruling (same file, :235-236): "D24: (c) (If python does exactly the
  same)" and "D24 (c) : Lets do python way". Python still builds every record that way
  (`python/_confluentkafka.c:2487-2535`), so this stage makes .NET differ from Python's mechanism (not from Java's
  API). A new row would supersede 300 for .NET; `dotnet/design/current/STATUS.md:16` gives 653 as the next free row
  (to confirm, §14).
- **FM §A4** (FM:732-740): "**The topic is read when the record is built.** `ProducerRecordOptionsBuilder_set_topic_err`
  copies its NUL-terminated `topic` … No interned topic cache." and "**Every record is built through the
  OptionsBuilder** (ledger 300), as Python's binding builds it: …". Must say: three shapes and their calls; the topic
  buffer stays call-scoped; the core keeps the thread's last topic.
- **FM §A2** (FM:483-486, table rows FM:507-509): the per-send builder and options handles exist only for a record
  with headers and a timestamp; the `RecordHeaders_t` is freed after the constructor or `set_headers_err`. The BH line
  numbers in that table are from an older header (BH:52764 and others) and get today's.
- **CL:36**: "build the record (OptionsBuilder)". **CL:409-411**: "the serialized bytes and the record's sealed headers
  flow into the record that `ProducerRecord_with_options` builds through the OptionsBuilder, for every record, as
  Python's binding builds it (ledger 300; …)".
- Not changed: the header copy (ledger 301, FM:741-748), root `CLAUDE.md:298` (key and value stay borrowed), any public
  XML doc (none mentions the build).

## 9. Tests

**Baseline.** With the `kafka` submodule checked out, the tree of `8d0b52c31` (whose `dotnet/src` and unit tests
`f03996dbf` leaves unchanged; it touches only the perf harness's docs and one comment) passes in full: net10.0 unit
tests 10280 passed, 0 failed, 50 skipped (10330); NetStandard 10278 / 0 / 50 (10328); integration tests 54 / 54.
The 50 skipped tests carry their reasons in the test files. The Actor reruns them at the start; after the change a
failure is fixed or reported, never edited away.

**Existing tests that cover the build** and what path they take after the change:

| Test | Path after |
|---|---|
| PRB `BuildRecord_WithHeaders_ReadsBackEveryFieldAndEachHeaderInOrder` (PRB:44-83, timestamp 42) | OptionsBuilder |
| PRB `BuildRecord_WithoutHeaders_HasNone_AndJavasNullsForTheUnsetFields` (PRB:85-107, nulls, `null` or empty headers) | no-headers constructor |
| PRB `BuildRecord_AHeadersRemovedToEmpty_SendsNoHeaders` (PRB:109-127) | no-headers constructor |
| `ProducerSendPinLifetimeTests.Pin_NativeAndArraySlices_PassTheirOffsetPointersToTheNativeRecord` (:140-187) | no-headers constructor; reads back the key and value pointers, so a swap of the two `IntPtr` parameters fails here |
| `NativeAbiConformanceTests.EveryDllImport_MatchesTheGeneratedHeader` (:47-61) | checks the two new imports' C types |
| `NativeMethodsPrelinkTests` (:35-73) | resolves the two new entry points; count 1031 → 1033 |
| `PublicProducerRecordTests` (`NegativeTimestamp`, `NegativePartition`, :38-40, :219-223) | unchanged: the managed refusal |
| the five producer allocation-budget files (`PublicSyncProducerSendAllocationBudgetTests`, `PublicProducerSendAllocationBudgetTests`, `PublicProducerDeliveryCallbackAllocationBudgetTests`, `PublicProducerDeliveryAllocationBudgetTests`, `PublicProducerHeadersAllocationTests`) | all on the mocks, so all on the new paths (the headers test, `:120-122`, has no timestamp) |
| broker tests `KafkaProducerBrokerTests` (`SizedRecord` / `TombstoneRecord` with a timestamp, :418-423; `HeadersRecord` without, :402-404) | the two constructors |

**Allocation budgets.** They measure managed allocations only (`GC.GetAllocatedBytesForCurrentThread`,
`PublicSyncProducerSendAllocationBudgetTests.cs:229-235`). Neither path allocates managed memory for a topic under the
stack bound, so every budget keeps its number; the Rust-side saving (§4) is not seen by them. The Actor reports each
budget test's printed measurement before and after; no budget changes.

**New tests** (PRB unless noted; no existing test is rewritten):

1. `BuildRecord_WithoutHeaders_ReadsBackEveryField`: non-ASCII topic, partition 3, timestamp 42, key, value; no headers.
2. `BuildRecord_WithHeadersAndNoTimestamp_ReadsBackEveryFieldAndEachHeaderInOrder`: the six headers of PRB:47-54
   (`null` value, empty value, non-ASCII key, duplicates, a 400-character key), timestamp -1.
3. `BuildRecord_WithHeadersAndNoTimestamp_HasJavasNullsForTheUnsetFields`: `null` partition, key and value; one header.
4. `BuildRecord_ATopicLongerThanTheStackBuffer_ReadsBackUnchanged`, one case per shape: `new string('t', 400) + "-é"`
   (1210 bytes of capacity, over 1024), read back unchanged.
5. `BuildRecord_ANegativePartitionOrTimestamp_ReadsBackAsJavasNull`, one case per shape: an internal
   `SerializedProducerRecord` with partition -5 and timestamp -7 (the public constructor refuses them) reads back -1,
   so each shape maps a negative value alike.
6. `BuildRecord_EachConstructorShape_ReadsBackAsTheOptionsBuilderBuildsIt`: the same record built by its constructor
   and by `BuildRecordWithOptions`, every field and header compared, so a later core change that makes them differ
   fails here.
7. `KafkaProducerBrokerTests` (integration, skipped without Docker): `Send_DeliversTheHeadersAndTheTimestamp_OfARecordWithBoth`
   and `AsyncSend_…`: the only shape no broker test covers today; it checks the consumed headers and the delivered
   timestamp.

**Existing tests to edit (your approval):**

- `NativeMethodsPrelinkTests.cs:32`: `ExpectedImportCount = 1031` → `1033`.
- PRB:30-34, the class summary: "built through the record OptionsBuilder" → by a constructor or the OptionsBuilder.

**Other checks.** `dotnet format --verify-no-changes`; the net462 build (CL §7); `make -C dotnet perf-unit-test-dotnet`
(`dotnet/Makefile:542`); the gate `make -C dotnet verify` (`dotnet/Makefile:282-286`; root `Makefile:122-126`).

## 10. Files that change

| File | Change |
|---|---|
| `dotnet/src/Confluent.Kafka/Internal/Interop/NativeMethods.cs` | the two constructor imports |
| `dotnet/src/Confluent.Kafka/Internal/Interop/ProducerSendMarshal.cs` | `BuildRecord` picks the shape; `Construct` / `Call`; `BuildHeaders` split out of `SetFields`; `BuildRecordWithOptions` (today's `BuildRecord`, `internal`); `Utf8Capacity`; the class summary |
| `dotnet/tests/Confluent.Kafka.UnitTests/Interop/ProducerRecordBuildTests.cs` | new tests 1-6; the summary (approval) |
| `dotnet/tests/Confluent.Kafka.UnitTests/Interop/NativeMethodsPrelinkTests.cs` | 1031 → 1033 (approval) |
| `dotnet/tests/Confluent.Kafka.IntegrationTests/KafkaProducerBrokerTests.cs` | new test 7 |
| `dotnet/design/history/M27/P4-one-call-record-build/PLAN.md` | this plan |
| last step, after your approval | `dotnet/CLAUDE.md`, `ffi-marshalling.md` (§8), the new ledger row, the STATUS entry |

No Rust core, C header, Python or public API change. Commits: the code with its unit tests; the broker tests; the
measurement report; the rule texts once approved; one comment-only commit (CL §4 Comments, rule 8).

## 11. What could break

- **Three build paths instead of one.** A later core change to one constructor could make them differ. Mitigated: the
  core validates in one place (CPR:320-372), and test 6 compares the paths.
- **The mocks change too.** Every mock send now goes through a constructor (§5); their history and counts do not
  depend on how the record was built.
- **Per-thread topic cache.** One topic name per OS thread that built a record stays in memory until the thread ends
  (FPR:85-90). A thread that alternates topics allocates one name per record, still fewer than today's two or three.
- **ABI drift.** A changed constructor signature fails `NativeAbiConformanceTests`; a swapped key and value fail the
  read-back tests.
- **A core panic's message** names the constructor instead of the builder function (only on a core bug).
- **Rules out of step** until the last step: until the texts land, FM §A4 says every record uses the OptionsBuilder. The
  Critic reviews against this plan's decisions.

## 12. How it is measured

The same local setup as Stages 1–3: 3 Kafka 4.4.0 brokers in Docker, PLAINTEXT; the client container on the same
network; client on vCPUs 0–8, brokers on 9–17 (`dotnet/design/history/M27/P2-perf-harness-settings/PLAN.md:117-122`);
30 s warmup + 120 s; a fresh cluster and topic per run; the cloud driver's harness environment, `SOCKET_BUFFER_BYTES`
unset. Built with `cargo xtask perf-cloud build --group dotnet` (`rust/xtask/src/perf_cloud.rs:315-317`, `:2271-2318`:
the `release-cdylib` library and the PerfV3 / PerfV2 publishes).

**What the harness exercises.** PerfV3 sends `new ProducerRecord<byte[], byte[]>(topic, value: value, key: key)`
on both arms (`dotnet/tests/Performance/PerfV3/V3Backends.cs:107`, `:110`, `:142`, `:161`): no headers, no timestamp,
no partition. So the runs measure only the no-headers constructor (`with_partition_timestamp_key` with -1, -1); the
headers paths are covered by tests only (§13 D4).

**A/B.** Before = the Stage 3 build at `2a878e823`, from a separate worktree; after = this stage's tip.
`git diff 2a878e823 f03996dbf -- dotnet/src` changes doc and code comments and one error message
(`CallbackWaitTimeoutMessage`, `NativeProducer.cs:54-56`), nothing on the send path; the harness differs only in a doc
comment (`dotnet/tests/Performance/PerformanceCommon/PerfEnv.cs:75-76`); `rust/` does not differ.

Per value size: Rust sync and async before, Rust sync and async after, librdkafka sync and async once (PerfV2 is the
same code in both trees) = 6 runs per size per pass; 100 B and 1 KiB; 3 passes with the order alternating = 36 runs
(about 2 h). A run is set aside, and run again, when it gives no result; when the first 2 s of its measured window are
below 40% of the later rate; or when it is more than 15% below both other runs of its cell.

The report shows per cell: mean msg/s, every run's msg/s, p50 and p99 latency, CPU, the after/before change for the
Rust clients, and Rust against librdkafka, next to the Stage 3 table. No gain is predicted: the change removes 9 native
calls and 4 (blocking) or 5 (async) Rust allocations per record on the sending thread (§2.3, §4), and the runs say
whether that shows.

## 13. Decisions for you

**D1 — a record with headers and a timestamp.**
(a) Three shapes: each record takes the cheapest call the C ABI has; the OptionsBuilder only for headers and a
timestamp (the reference). (b) Two shapes: no headers → constructor; any headers → OptionsBuilder as today; one path
fewer, but a headers record keeps 18 + n calls. (c) A core entry point covering all six fields: against root
`CLAUDE.md:58`, a Mode B core task. **Recommendation: (a).** The OptionsBuilder path must stay either way unless (c).

**D2 — departing from ledger 300 and from Python's mechanism.** (a) Keep the change if the runs show a gain: a new
row supersedes 300 for .NET, and a note goes to the Python owners (Python builds every record through the
OptionsBuilder). (b) Drop the stage and keep every record on the OptionsBuilder. **Recommendation: (a)**, decided on
the measurement report, before the rule texts are drafted.

**D3 — the two test edits of §9** (the import count, and PRB's summary). **Recommendation: approve both.** Every other
existing test stays as it is; a test that fails for a reason not listed is reported, not edited.

**D4 — the headers paths are not measured** (§12). (a) Accept: unit and broker tests only. (b) Add a headers and
timestamp mode to PerfV3 first: a harness change with its own review. **Recommendation: (a).**

## 14. Not verified

- Nothing was built or run for this plan. That the two new imports pass `NativeAbiConformanceTests`, that the count
  becomes 1033, and that the existing tests pass on the new paths is read from the code; the Actor's run confirms it.
- BH is assumed to match the tip's Rust code: it was generated on 2026-12-22, and no commit after 2026-12-14 touches
  `rust/src`, `rust/build.rs`, `rust/cbindgen.toml`, `rust/build_support` or `rust/ffi-macros`. The Actor regenerates
  it (`make -C rust devel-build-all-features`) before the tests.
- The Rust allocation counts of §4 are read from the code, not measured.
- Where the ledger itself lives is not found; row 300 is cited from the M21/P2 plan, and the next free row (653) from
  STATUS.md:16, which may be out of date.
- The set-aside rules are as given for this stage; Stage 3's plan only says "Same set-aside rules" (P3 PLAN:614).

## 15. Ledger rows

For `DOTNET-PORT-DECISIONS.md`, the ledger outside this repository (STATUS.md:328: "the repo-root ledger"). Its last
row is 652, so this phase's row is 653 (also STATUS.md:16; M27 Stages 1–3 took none). The owner adds row 653 and sets
row 300's Status in that file, together with this commit. In the ledger's columns:

| # | ID in the evaluation doc | Decision | My pick | Status | Ruling and notes | Date |
|---|---|---|---|---|---|---|
| 653 | new (PM, M27/P4 PLAN D1, D2); supersedes 300 | The record build | (a) one constructor call where one fits | Agreed | Pranav: "Agreed, keep it" (2026-12-28), on the measurement report, after D1 (a) and D2 (a) (2026-12-26, this plan's Status). A record without headers is built by `kafka_producer_ProducerRecord_with_partition_timestamp_key`; one with headers and no timestamp by the header block, then `kafka_producer_ProducerRecord_with_partition_key_headers`; only one with headers and a timestamp goes through the OptionsBuilder, as no C constructor takes both. The record's shape picks the call. Per record the build goes from 10 native calls to 1 without headers and from 14 + n to 4 + n with n headers and no timestamp; the core builds no builder or options object and reuses the thread's last topic name instead of copying it (§2.3, §4). Measured against Stage 3, no headers: 100 B laptop +4.6% sync / +5.2% async, cloud +5.3% / +5.1%. 1 KiB: laptop, same session, sync −3.4% (419,410 vs 434,144 msg/s; every Stage 4 run below every Stage 3 run) and async +0.9% (391,059 vs 387,381); cloud, one run per client, sync −2.0% (454,035 vs 463,476) and async +2.7% (436,341 vs 424,748). Later laptop sessions running the Stage 4 send path measured 1 KiB sync at 430,995–434,442 msg/s (four sessions), so the 1 KiB sync effect is not settled. Python still builds every record through the OptionsBuilder (`python/_confluentkafka.c:2487-2542`); a note goes to its owners. In M27/P4, `bdb445166`. Supersedes 300. | 2026-12-28 |

Row 300: its Status becomes "Superseded by 653", as rows 597 and 598 were for 608 and row 139 for 140.
