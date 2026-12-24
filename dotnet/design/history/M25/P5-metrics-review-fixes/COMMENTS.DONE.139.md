# COMMENTS.DONE.139 — PR #362 against current master, after the rebase (dotnet-critic 139)

Scope: what the rebase onto master `0b6d35088` leaves missing or wrong. Line numbers are at `678f981c3`.
Three items, all Low. None is in the shipped library's code.

## 139-1: the newest STATUS entry points at a bullet that is not there, and the file's newest "next unused" numbers are already used (Low)

- **File:** `dotnet/design/current/STATUS.md:10` and `:25`.
- **Defect:**
  - Line 10 (Milestone 25 / Phase 5) says "see **Rebase onto master** below", but the entry has no such bullet, and
    no other place in the file has it.
  - The Phase 5 entry does not end with a "Next unused dotnet N" line, as the other entries do. The first one a
    reader meets is Phase 4's (line 25), "Next unused dotnet N: 141; the next ledger row is 670". Phase 5, right
    above it, is N=141 and holds rows 670-680. The next phase that follows it takes numbers in use, which is what
    `678f981c3` just repaired.
- **Conflicts with:** `678f981c3` itself (Phase 5 = N 141, rows 670-680), and the closing line of the file's other
  entries.
- **Smallest fix:** add the "Rebase onto master" bullet to the Phase 5 entry, or drop the reference, and end the
  entry with "**Next unused dotnet N: 142**; the next ledger row is 681." Line 25 can stay, as the older entries keep
  theirs.

**Fixed.** The Phase 5 entry has the **Rebase onto master** bullet the header names, and ends with "Next unused
dotnet N: 142; the next ledger row is 681".

## 139-2: the reason given for the CKRDA0004 suppression is false since #373 (Low)

- **File:** `dotnet/tests/Confluent.Kafka.UnitTests/NativeMetricRegistry.cs:131-132`.
- **Defect:** the comment says "CKRDA0004 accepts no catch that returns a value". Master's #373 (`484bb40df`) made the
  analyzer accept a catch or finally block that returns a constant or `default`
  (`dotnet/analyzers/Confluent.Kafka.Analyzers/NativeCallbackAnalyzer.cs`, `Body.Of` and `IsConstant`). The
  suppression is still needed, for other reasons: each catch calls `Environment.FailFast`, a method of another type,
  and returns `IntPtr.Zero`, a static field and not a constant; and `Measure` is a body that only returns a constant,
  which `Body.Of` does not accept outside a `try`.
- **Conflicts with:** `484bb40df` (#373).
- **Smallest fix:** reword the sentence, for example: "CKRDA0004 accepts neither a catch that calls another type's
  method (`Environment.FailFast`) nor a body that only returns a constant, so it cannot see that: ...". Keep the
  pragma.

**Fixed.** The comment names the two forms the analyzer does not accept, a catch that calls another type's method
and a body that only returns a constant; the pragma stays.

## 139-3: the "Undefined enum values" rule does not name `Sensor.RecordingLevel` (Low)

- **File:** `dotnet/CLAUDE.md:1052-1060`.
- **Defect:** the bullet lists, enum by enum, what a number that names no member does. It gives "Java's
  `IllegalArgumentException` with Java's message" for `IsolationLevel` (`forId`) and `ElectionType` (`valueOf(byte)`)
  only. The PR adds a third enum that answers this way: `KafkaMetric.Config(MetricConfig)` with
  `(Sensor.RecordingLevel)3` throws `forId`'s message (`MetricConfigMarshal.Validate` ->
  `RecordingLevelMethods.RequireDefined`), pinned by
  `PublicKafkaMetricMembersTests.Config_ARecordingLevelNoMemberHas_ThrowsForIdsIllegalArgumentException`. The code is
  right and follows the rule; only the list is incomplete. This gap predates the rebase, and critics 135 and 138 did
  not record it.
- **Conflicts with:** `dotnet/CLAUDE.md` section 3, the same bullet, which is where a call that differs from Java is
  recorded.
- **Smallest fix:** "for `IsolationLevel` and `Sensor.RecordingLevel` (`forId`) and `ElectionType` (`valueOf(byte)`)".

**Fixed.** The bullet reads "for `IsolationLevel` and `Sensor.RecordingLevel` (`forId`) and `ElectionType`
(`valueOf(byte)`)".

## Checked, no finding

- C ABI: every `[DllImport]` the PR adds or changes, the test-only ones included, matches
  `rust/target/include/confluent_kafka_bindings.h` in name, argument order and types, `out_err` and ownership. Master
  changed nothing under `rust/src/ffi` or `rust/src/common/metrics` since the merge base.
- The metrics view is taken in `Start`, before the preview warning; `PreviewWarning.Log()` cannot throw; no teardown
  path frees the view.
- The eight metrics test classes pass against the library's netstandard2.0 build, in
  `Confluent.Kafka.UnitTests.NetStandard` (156 passed, filtered, no build).
- `==` / `!=`: none of the PR's code or tests compares two `MetricName` or `Quota` values with an operator and expects
  value equality, which #373 would have turned into a reference comparison without a build error.
