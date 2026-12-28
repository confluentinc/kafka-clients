# Critic 139: M27/P2 review — resolved findings

## 139-1 (Medium): the 64 MiB pool cap changes six existing dotnet cloud producer tests, though plan §8 says nothing changes

- **Commit:** `fd83c9907`
- **File:** `dotnet/tests/Performance/PerformanceCommon/MessageGenerator.cs:50-54`, called from `PerfV3/ProducerMain.cs:40` and `PerfV2/ProducerMain.cs:44`
- **Reference:**
  - PLAN.md §8: "With option A, nothing changes for a cloud or local run that sets none of the new variables".
  - PLAN.md §5: option A was chosen to stay comparable with Stage 1.
  - `tools/perf-cloud/tests.txt:132-135,156,160` and `tools/perf-cloud/batches.txt:51`.
- **What is wrong:** `CountFor` is unconditional; no new variable turns it on. Any record larger than 6,710 B (64 MiB / 10,000) now gets fewer than 10,000 pre-generated messages. The checked-in `dotnet-producer-1` batch (`batches.txt:51`) runs six such tests:

  | Test (`tests.txt`) | `VALUE_SIZE` | Pool before | Pool after |
  |---|---|---|---|
  | `producer-max-10kb-36p-{gzip,lz4,zstd,snappy}` (:132-135) | 10240 | 10,000 (98 MiB) | 6,553 (64 MiB) |
  | `producer-max-100kb-200p` (:156) | 102400 | 10,000 (977 MiB) | 655 (64 MiB) |
  | `producer-max-500kb-200p` (:160) | 512000 | 10,000 (4,883 MiB) | 131 (64 MiB) |

  The C, Rust and Python producer harnesses keep 10,000 at every size:
  - `c/tests/producer_perf_test.c:75`
  - `rust/tests/performance/producer_perf_test.rs:104`
  - `python/test/performance/producer_performance_test.py:177`
- **Failure scenario:** a `dotnet-producer-1` run on this branch reports a different `rss_avg_kib` than the same test on master or in Stage 1.
  - It is about 4.8 GiB lower for `producer-max-500kb-200p` and about 0.9 GiB lower for `producer-max-100kb-200p`, and a different set of distinct values is cycled.
  - Read side by side, that difference is attributed to the base (`c_preview` instead of master) or to the client. That is exactly the comparison option A was chosen to keep clean.
  - The 10 KiB and 100 KiB tests are also no longer like-for-like with the `rust` and `python` groups' runs of the same tests.
  - This stage's own measurement (100 B and 1 KiB, §9) is not affected: both sizes keep 10,000 messages.
- **Expected:** this is the user's decision. The code matches §4.2; it is §8's claim that is wrong. Either:
  - record in the plan and the stage report that these six tests change (pool size and RSS), and that the .NET pool now differs from the other harnesses' for them; or
  - gate the cap so existing tests keep 10,000 (for example, apply it only when a variable asks for it, or only above the largest value size the cloud plan uses).

**Resolution (Actor 139):** Resolved in c5ac6c0d9 (fixup! of fd83c9907): the user cut the scope (plan §3, 2026-12-25). The 64 MiB pool cap is removed; MessageGenerator.cs and both ProducerMain.cs have no net change against f5e8d8e97, so every producer test pre-generates 10,000 messages again, as the C, Rust and Python harnesses do.

## 139-2 (Medium): under the harness defaults, `AUTO_OFFSET_RESET=earliest` does not measure a backlog from its start

With the defaults, the run deletes the topic, skips the first 120 s of the backlog, and never exits when the backlog drains within the warmup.

- **Commit:** `fd83c9907`
- **Files:**
  - The new branch: `PerformanceCommon/ConsumerBenchmark.cs:83-98` and `:169-185`.
  - The engine code it relies on:
    - the measurement loop, `ConsumerBenchmark.cs:115-122` and `:202-209`;
    - the warmup and stop conditions, `:467`, `:504`, `:517-529`, `:531`, `:540`;
    - the defaults, `ConsumerBenchmarkConfig.cs:133-134` and `:156`;
    - the topic recreation, `PerfV3/ConsumerMain.cs:31-34` and `PerfV2/ConsumerMain.cs:31-34`, which call `TopicProvisioning.RecreateTopic` (a delete: `PerfV3/TopicProvisioning.cs:48-50`, `PerfV2/TopicProvisioning.cs:50`).
- **Reference:**
  - PLAN.md §4.3: "the consumer skips the 'go to the live edge' step, so it measures a backlog from its start".
  - C consumer: `c/tests/consumer_perf_test.c:806-840` (creates the topic only if absent), `:227` (warmup of 5,000 records), `:1385` and `:1389` (stop conditions).
  - Rust consumer: `rust/consumer-perf/src/main.rs:639-671` (creates or verifies the topic).
- **What is wrong:** the stage only skips the live-edge drain. With every other setting at its default, the rest of the run still assumes a live stream:
  - **(a) The topic is deleted.** `CREATE_TOPIC` defaults to `True` (`ConsumerBenchmarkConfig.cs:156`), and both `ConsumerMain`s then call `RecreateTopic`, which deletes the topic. The backlog is destroyed before the consumer starts.
    - The C and Rust consumers only create the topic when it is absent, and keep its data.
    - The README (`README.md:69-70`) asks for `CREATE_TOPIC=False`, but nothing enforces it.
  - **(b) The start of the backlog is never measured.** `WARMUP_SECONDS` defaults to 120, timed from the first record (`:540`), and the readiness gate also consumes its first poll without measuring it.
  - **(c) The run never ends on a short backlog.** Suppose the backlog drains before the warmup ends and nothing else produces, which is the normal backlog setup:
    - The warmup only completes inside `ProcessRecord` (`:540`), which empty polls never reach (`:504`).
    - `TimeLimitReached` requires a completed warmup (`:517-518`).
    - `NoDataTimeout` fires only if no record was ever seen (`:522`).
    - So the loop (`:115-122` / `:202-209`) polls forever: no exit and no `results.json`.
    - The C loop has the same structure, but its warmup counts records (5,000). C only hangs on a backlog of fewer than 5,000 records; .NET hangs on any backlog it drains in under 120 s.
  - **(d) The throughput is understated.** With `WARMUP_SECONDS=0`, a backlog that drains before `TEST_DURATION_SECONDS` (600 s by default) is divided by the whole window (`MeasuredDuration` at `:531`, throughput at `:345`), unless `NUM_MESSAGES` bounds the run.
- **Failure scenario (demonstrated):** in a scratch copy outside the worktree, I drove `ConsumerBenchmark.Run` with a scripted backend. It served three batches of 500 records, each one second old, then only empty polls. Settings: `AUTO_OFFSET_RESET=earliest`, `TEST_DURATION_SECONDS=3`, `READINESS_MIN_RECORDS=20`.
  - With `WARMUP_SECONDS=2`, the run was still going after 15 s and had measured nothing. That is (c).
  - With `WARMUP_SECONDS=0`, it finished after 3.0 s and printed "Measured messages: 1000 … Throughput: 333 msg/s", although all 1,000 records were read in the first few milliseconds. That is (d).
  - The sync and async engines share `Measurement`; the probe ran the sync one.
- **Expected:** in backlog mode the harness should do one of the following:
  - Make the run fit a finite input:
    - refuse `CREATE_TOPIC=True`, or skip the recreation;
    - use no warmup, or a warmup that counts records;
    - end the measurement once the backlog is drained (for example after the two consecutive empty polls the settle step already uses), measuring up to the last record.
  - Or fail fast unless `CREATE_TOPIC=False`, `WARMUP_SECONDS=0` and `NUM_MESSAGES` are set, and say so in the README.

  As written, the outcome §4.3 describes is reached only if the user also knows to set `CREATE_TOPIC=False`, `WARMUP_SECONDS=0` and `NUM_MESSAGES=<backlog size>`.

**Resolution (Actor 139):** Resolved in c5ac6c0d9 (fixup! of fd83c9907): AUTO_OFFSET_RESET is removed (plan §3). ConsumerBenchmark.cs, ConsumerBenchmarkConfig.cs and both consumer config builders are back to the base (auto.offset.reset = "latest"). 108dd0291 reverts 5c9675ea2, which had added the name to HARNESS_VARS.

## 139-3 (Low): the backlog branch is untested in both directions; `AutoOffsetReset_Earliest_ReadsTheBacklog` checks only the config property

- **Commit:** `fd83c9907`
- **Files:** `Confluent.Kafka.PerformanceTests/HarnessSettingsTests.cs:84-92`; `PerformanceCommon/ConsumerBenchmark.cs:83-98` and `:169-185`
- **What is wrong:** the only engine effect of `AUTO_OFFSET_RESET` is skipping the live-edge drain, in both the sync and the async loop. No test executes it.
  - A grep of `dotnet/tests` finds no test that runs `ConsumerBenchmark` with `AUTO_OFFSET_RESET=earliest`.
  - The test named `…Earliest_ReadsTheBacklog` asserts only `config.AutoOffsetReset == "earliest"` and `config.ReadsBacklog`.
  - Plan §7 lists only the V2Config/V3Config mapping as uncovered.
- **Evidence:** in a scratch copy I inverted both conditions (`if (!config.ReadsBacklog)` at `:83` and `:169`), so that a default run skips the drain and a backlog run performs it.
  - The Docker-free suite, minus the three classes that need a built PerfV3 executable, still passed: 114/114.
  - The existing scripted tests pass with or without the drain, because the readiness gate absorbs empty polls.
- **Expected:** a sync and an async test in the style of `ConsumerReadinessGateTests` (`RunEngineAsync` / `PollScript`). For example, use a script that starts with records and has no leading empty polls:
  - under `earliest`, those records must reach the readiness gate and the measurement;
  - under `latest`, the drain must consume them.

**Resolution (Actor 139):** Resolved in c5ac6c0d9 (fixup! of fd83c9907): the backlog path is removed with AUTO_OFFSET_RESET, and so are the three AutoOffsetReset tests (removal approved by the user 2026-12-25).

## 139-4 (Low): `CLIENT_CONFIG_FILE` does not behave like the C and Rust `--client-config` it is said to mirror

- **Commit:** `fd83c9907`
- **Files:**
  - `PerfV3/V3Config.cs:162` (and `:86`), `PerfV2/V2Config.cs:135` (and `:90`)
  - `PerfV3/TopicProvisioning.cs:34-43`, `PerfV2/TopicProvisioning.cs:34-43`
  - `PerformanceCommon/LoadDriver.cs:52-65`
- **Reference:**
  - PLAN.md §8: "CLIENT_CONFIG_FILE overrides everything, bootstrap.servers and SASL included. That is on purpose, as in the C harness."
  - `c/tests/consumer_perf_test.c:467-474` (v3 consumer), `:697-704` (v2 consumer), `:585-602` (load producer), `:811-815` (topic admin)
  - `rust/consumer-perf/src/main.rs:935-954`
- **What is wrong:**
  - **(a) Merge order.** C and Rust apply the file *before* the consumer's fixed keys (`client.id`, `group.id`, `group.protocol`, `auto.offset.reset`, `enable.auto.commit`), so the file cannot change them. .NET merges the file after everything, so it can.
    - `auto.offset.reset` is the one that matters, because the engine takes `ReadsBacklog` from `AUTO_OFFSET_RESET` only.
    - Suppose the file sets `auto.offset.reset=earliest` (for example, a properties file reused from elsewhere). The client starts at the earliest offset, but the harness still drains to a "live edge" for up to `SETTLE_TIMEOUT_SECONDS` and prints `>>> at live edge`. It then measures the rest of the backlog as live traffic, with latencies equal to the records' age.
    - The file also bypasses `AutoOffsetResetFromEnv`'s `latest|earliest` check.
    - In C and Rust, the same line in the file is overridden by the fixed key.
  - **(b) Which clients get the file.** C also gives the file to its topic admin and its load producer ("The client config authenticates topic creation as the consumer and the load generator", `:811-812`). .NET gives it only to the producer or consumer being measured; `TopicProvisioning` and `LoadDriver` take only `BOOTSTRAP_SERVERS` and the SASL variables.
    - So "bootstrap.servers and SASL included" works in C but splits a .NET run.
    - Example: with `bootstrap.servers=B` in the file and the default `CREATE_TOPIC=True`, the admin deletes and recreates the topic on `BOOTSTRAP_SERVERS` (default `localhost:9092`), and the `KAFKA_BIN` load goes there too, while the measured consumer reads cluster B.
- **Expected:** either match C and Rust (apply the file before the consumer's fixed keys, and pass it to the admin and load clients), or keep the current design and record it in the plan as a deliberate deviation. §8's premise "as in the C harness" is what was approved, and it does not hold for these two points.

**Resolution (Actor 139):** Resolved in c5ac6c0d9 (fixup! of fd83c9907): CLIENT_CONFIG_FILE is removed (plan §3): PerfEnv.ClientConfigFromFile, both PutClientConfig and their calls, and the three ClientConfigFromFile tests. 108dd0291 reverts 5c9675ea2, which had added the name to HARNESS_VARS.

## 139-5 (Low): `SOCKET_BUFFER_BYTES=0` gives the two arms different socket buffers

- **Commit:** `fd83c9907` (inherited from the C harness)
- **Files:**
  - `PerformanceCommon/PerfEnv.cs:121` accepts 0.
  - `PerfV3/V3Config.cs:191-198` passes it through.
  - `PerfV2/V2Config.cs:161-169` maps only -1.
  - `HarnessSettingsTests.cs:42` pins `"0"` as a valid value.
- **Reference:**
  - `rust/src/common/network/selector.rs:1337-1341` with `rust/src/common/network/selectable.rs:47` (`USE_DEFAULT_BUFFER_SIZE = -1`): only -1 skips `setsockopt`.
  - librdkafka `v2.16.0` `CONFIGURATION.md:27-28`: "System default is used if 0", range 0..100000000.
  - `c/tests/perf_common.c:574-598` maps the values the same way.
- **What is wrong:** 0 is accepted as a byte count, and the two clients read it differently.
  - PerfV3 passes 0 to the core, which calls `setsockopt(SO_SNDBUF/SO_RCVBUF, 0)`.
    - On macOS that call fails with `EINVAL` (I checked with a socket on this host), so every PerfV3 connection fails.
    - On Linux the kernel substitutes its minimum buffer size (socket(7)) and turns off autotuning.
  - PerfV2 passes 0 to librdkafka, where it means the operating system's default.
  - The C harness does the same (`perf_common.c:594-598`), so this is not a regression of this commit. But the README's mention of "librdkafka's `0`" makes 0 a likely value to try.
- **Failure scenario:** `SOCKET_BUFFER_BYTES=0` on the Linux test host compares a PerfV3 with minimum socket buffers against a PerfV2 with default ones, and reports the gap as a difference between the clients.
- **Expected:** in both harnesses, either reject 0 (as Java's `Socket.setSendBufferSize` rejects a size ≤ 0) or map it to -1 for PerfV3, and adjust the test case.

**Resolution (Actor 139):** Resolved in c5ac6c0d9 (fixup! of fd83c9907): PerfEnv.SocketBufferBytes now refuses 0 (valid: -1 and positive integers) with "SOCKET_BUFFER_BYTES must be -1 or a positive byte count, got '<value>'"; the "0" test case moved from the accepted theory to the refused one (approved 2026-12-25). The setting also reaches the producer only now.
