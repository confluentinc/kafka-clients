# M27 Stage 2 — the .NET perf producer takes `SOCKET_BUFFER_BYTES`

Status: agreed 2026-12-25, with option A of §5; scope cut on 2026-12-25 after review 139 (§3). Actor and Critic
number: N=139 (the highest N in `dotnet/design/current/STATUS.md` was 138).

## 1. What this stage does, in one paragraph

The .NET perf harnesses are two programs: **PerfV3** (the .NET client over the Rust core) and **PerfV2** (the
.NET client over librdkafka). Today their producer cannot set the socket buffer size. The C, Rust and Java harnesses
can, with `SOCKET_BUFFER_BYTES`. This stage gives the .NET producer the same setting, and nothing else: only what the
100 B and 1 KiB producer tests need. It changes test tools only: no client code, no Rust core, no C header.

## 2. Where it happens

- Branch `dev_prashah_m27_dotnet_perf`, made from `esabellico/c_preview` at
  `f5e8d8e97e2f2820b5e4977896d9ef632b32dfeb`.
- The reference commit `1c6b9c8db` (on `dev_prashah_dotnet_perf_c_preview`) was cherry-picked as `fd83c9907`.
  Its parent is exactly `f5e8d8e97`, so it applied with no conflict. §3 says which parts of it stay.

## 3. Review 139 cut the scope (decided 2026-12-25)

The reference commit brought four settings. The Critic confirmed the cherry-pick is identical to the reference, and
found real problems in three parts this investigation does not need:

| Part of `1c6b9c8db` | Finding | Decision |
|---|---|---|
| Message pool capped at 64 MiB | 139-1: it shrinks six existing .NET cloud tests (10 KiB, 100 KiB, 500 KB values), while the C, Rust and Python harnesses always build 10,000 messages | removed |
| `AUTO_OFFSET_RESET` (backlog consumer) | 139-2: with the defaults the topic is recreated and a drained backlog never ends the run; 139-3: the backlog path has no test | removed |
| `CLIENT_CONFIG_FILE` | 139-4: merged after the consumer's fixed keys and not given to the topic admin or load producer, unlike C | removed |
| `SOCKET_BUFFER_BYTES` | 139-5: `0` means "operating system's size" to librdkafka but a real `setsockopt(…, 0)` to the Rust core | kept, producer only; `0` is now refused |

Because the two removed variables are no longer read, the `HARNESS_VARS` change (`5c9675ea2`, which added them to the
driver's list) is reverted too. `SOCKET_BUFFER_BYTES` was already on that list (`rust/xtask/src/perf_cloud.rs:252`).

## 4. The setting, before and after

```
BEFORE (today)
  PerfV3 producer ──► config has no socket keys ──► Rust core uses its defaults:
                                                     send.buffer.bytes 131072, receive.buffer.bytes 32768
                                                     (rust/src/producer/producer_config.rs:266-279)
  PerfV2 producer ──► config has no socket keys ──► librdkafka uses its default 0 = the operating system's size
                                                     (librdkafka v2.16.0 CONFIGURATION.md:27-28)

AFTER
  SOCKET_BUFFER_BYTES=-1 ──► PerfEnv.SocketBufferBytes() = -1
        ├─► PerfV3 producer: send.buffer.bytes=-1, receive.buffer.bytes=-1
        │          the core then does not set the socket's buffers at all
        │          (rust/src/common/network/selector.rs:1337-1341: only a value other than -1 is set)
        └─► PerfV2 producer: socket.send.buffer.bytes=0, socket.receive.buffer.bytes=0
                   (librdkafka's word for "the operating system's size")

  SOCKET_BUFFER_BYTES=131072 ──► both producers get 131072
  SOCKET_BUFFER_BYTES=0, -2, abc ──► the harness stops at start:
        "SOCKET_BUFFER_BYTES must be -1 or a positive byte count, got '<value>'"
  SOCKET_BUFFER_BYTES not set (or empty) ──► nothing added: exactly as today (option A, §5)

  The consumers are not changed: they keep no socket setting, as today.
```

Unset and -1 behave as in the C harness (`c/tests/perf_common.h:223-226`, `c/tests/perf_common.c:574-598`). The C
harness accepts `0`; the .NET one refuses it, so the two producers can never get different buffers from one value.

## 5. Decision: an unset `SOCKET_BUFFER_BYTES` keeps the client defaults (option A, decided 2026-12-25)

The cloud driver never sets `SOCKET_BUFFER_BYTES`; it only removes it from each harness's environment
(`perf_cloud.rs:252`), and no cloud test sets it. With option A, a cloud run on this branch gives the Rust producer the
core's defaults (128 KiB / 32 KiB) and librdkafka its 0, as the C, Rust and Java harnesses and the Stage 1 master runs
do. The `-1` setting is one variable away (`SOCKET_BUFFER_BYTES=-1`) for any run that wants it.

## 6. Files that change (net, against the base)

| File | Change |
|---|---|
| `dotnet/tests/Performance/PerformanceCommon/PerfEnv.cs` | `SocketBufferBytes()` |
| `dotnet/tests/Performance/PerfV3/V3Config.cs` | `PutSocketBuffers`, called from `BuildProducerConfig` only |
| `dotnet/tests/Performance/PerfV2/V2Config.cs` | `PutSocketBuffers` (-1 → 0), called from `BuildProducerConfig` only |
| `dotnet/tests/Performance/Confluent.Kafka.PerformanceTests/HarnessSettingsTests.cs` | new: the `SocketBufferBytes` tests only |
| `dotnet/tests/Performance/Confluent.Kafka.PerformanceTests/PerfEngineCollection.cs` | `SOCKET_BUFFER_BYTES` in the list of variables each test resets |
| `dotnet/tests/Performance/README.md` | the setting |
| `dotnet/design/history/M27/P2-perf-harness-settings/PLAN.md` | this plan |

Back to the base (no net change): `MessageGenerator.cs`, both `ProducerMain.cs`, `ConsumerBenchmark.cs`,
`ConsumerBenchmarkConfig.cs`, the consumer half of both `V*Config.cs`, `rust/xtask/src/perf_cloud.rs`.

Commits: the plan, the cherry-pick `fd83c9907`, `5c9675ea2`, then fixup commits referencing them (the removal and the
refusal of `0` as `fixup! .NET perf harness: …`; the `HARNESS_VARS` change reverted). All with
`git -c user.name=prashah -c user.email=prashah@confluent.io`.

## 7. Tests that cover it

| What | Test |
|---|---|
| unset or empty keeps the defaults | `HarnessSettingsTests.SocketBufferBytes_UnsetOrEmpty_KeepsTheClientDefaults` |
| `-1` and `131072` are read | `HarnessSettingsTests` theory, 2 cases |
| `0`, `-2`, `abc`, `4294967296` are refused, with the exact message | `HarnessSettingsTests` theory, 4 cases (`0` moved here from the accepted cases, approved 2026-12-25) |
| The driver clears every variable the harnesses read | `cargo test -p xtask perf_cloud` (`harness_vars_cover_what_the_harnesses_read`) |
| Everything still compiles | build PerfV2, PerfV3, `Confluent.Kafka.PerformanceTests`, `Confluent.Kafka.IntegrationTests` (it compiles `PerfEnv.cs`: `Confluent.Kafka.IntegrationTests.csproj:37`) |
| Format | `dotnet format --verify-no-changes` on the four perf projects |
| All perf unit tests | `make -C dotnet perf-unit-test-dotnet` (`dotnet/Makefile:542-544`) |

**Not covered by a unit test:** the V2Config / V3Config mapping (-1 → 0 on PerfV2). The test project references only
PerformanceCommon (`Confluent.Kafka.PerformanceTests.csproj:53`). It is checked by a short local run with
`SOCKET_BUFFER_BYTES=-1`, reading the `Producer configuration:` lines the harness prints.

## 8. What could break

- A bad `SOCKET_BUFFER_BYTES` (including `0`) now stops the harness with the error above when it builds the
  producer's config: in `MODE=producer` with `CREATE_TOPIC=True`, after the topic was deleted and recreated; in
  `MODE=transactional`, before any topic work. Before, it was ignored.
- `Confluent.Kafka.IntegrationTests` compiles `PerfEnv.cs`, so a compile error there would break that build too.
- With option A, nothing changes for a cloud or local run that does not set `SOCKET_BUFFER_BYTES`.

## 9. How it is measured

The same local setup as Stage 1, unchanged:

- 3 Kafka 4.4.0 brokers in Docker, PLAINTEXT; the client in a Linux container on the same network.
- Client on vCPUs 0–8, brokers on 9–17.
- 30 s warmup + 120 s measured.
- A fresh cluster and topic per run, with the cloud topic's configs.
- The harness gets the cloud driver's environment, with `SOCKET_BUFFER_BYTES` unset (option A).
- Build: the driver's own `cargo xtask perf-cloud build --group dotnet`, run on this branch.

Runs: dotnet-rust against dotnet-librdkafka, sync and async, at 100 B and 1 KiB, 3 passes each (24 runs), with the
client order alternating. Before the 24 runs, one short run with `SOCKET_BUFFER_BYTES=-1` checks the printed settings
(§7).

The report puts this stage's table next to Stage 1's: mean msg/s, every run's msg/s, p50 and p99 latency, CPU, and
Rust compared with librdkafka. Stage 1 ran on master, so the difference between the two tables is the base
(`c_preview` instead of master); this stage changes nothing for these runs.
