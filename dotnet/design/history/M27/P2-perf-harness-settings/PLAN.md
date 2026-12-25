# M27 Stage 2 — the .NET perf harness takes the C harness's settings

Status: agreed 2026-12-25, with option A of §5. Actor and Critic number: N=139 (the highest N in
`dotnet/design/current/STATUS.md` is 138).

## 1. What this stage does, in one paragraph

The .NET perf harnesses are two programs: **PerfV3** (the .NET client over the Rust core) and **PerfV2** (the
.NET client over librdkafka). Today they cannot set the socket buffer size, cannot read a backlog, cannot take extra
client settings from a file, and always pre-build 10,000 messages. The C, Rust and Java perf harnesses can already do
the first three. This stage gives the .NET harnesses the same four settings. It changes test tools only: no client
code, no Rust core, no C header.

## 2. Where it happens

- New branch `dev_prashah_m27_dotnet_perf`, made from `esabellico/c_preview` at
  `f5e8d8e97e2f2820b5e4977896d9ef632b32dfeb`.
- The reference is commit `1c6b9c8db` on `dev_prashah_dotnet_perf_c_preview`. Its parent is exactly
  `f5e8d8e97`, so it applies with no conflict.

## 3. The reference commit is not enough on its own (checked)

The cloud driver has a test, `harness_vars_cover_what_the_harnesses_read` (`rust/xtask/src/perf_cloud.rs:5732`). It
reads the PerfV2, PerfV3 and PerformanceCommon sources (`:5771-5778`), finds every environment variable they read, and
fails if one is missing from the driver's list `HARNESS_VARS` (`:189`). The driver removes every variable on that list
before it starts a harness, so a stray value in the job cannot change one client and not the others (`:186-188`).

The reference commit reads two new variables, `AUTO_OFFSET_RESET` and `CLIENT_CONFIG_FILE`, and does not add them to
the list. I ran the test on `1c6b9c8db`:

```
test perf_cloud::tests::harness_vars_cover_what_the_harnesses_read ... FAILED
.../PerformanceCommon/ConsumerBenchmarkConfig.cs reads AUTO_OFFSET_RESET, which is not in HARNESS_VARS
```

So this stage is: **the reference commit, plus those two names in `HARNESS_VARS`.**

## 4. The four settings, before and after

### 4.1 `SOCKET_BUFFER_BYTES` (producer and consumer)

```
BEFORE (today)
  PerfV3 ──► config has no socket keys ──► Rust core uses its defaults:
                                            send.buffer.bytes 131072, receive.buffer.bytes 32768
                                            (rust/src/producer/producer_config.rs:266-279)
  PerfV2 ──► config has no socket keys ──► librdkafka uses its default 0 = the operating system's size
                                            (librdkafka v2.16.0 CONFIGURATION.md:27-28)

AFTER
  SOCKET_BUFFER_BYTES=-1 ──► PerfEnv.SocketBufferBytes() = -1
        ├─► PerfV3: send.buffer.bytes=-1, receive.buffer.bytes=-1
        │          the core then does not set the socket's buffers at all
        │          (rust/src/common/network/selector.rs:1337-1341: only a value other than -1 is set)
        └─► PerfV2: socket.send.buffer.bytes=0, socket.receive.buffer.bytes=0
                   (librdkafka's word for "the operating system's size")

  SOCKET_BUFFER_BYTES=131072 ──► both clients get 131072

  SOCKET_BUFFER_BYTES not set ──► nothing added: exactly as today (but see the decision in §5)
```

The C harness does the same: unset keeps each client's default, and -1 becomes librdkafka's 0
(`c/tests/perf_common.h:223-226`, `c/tests/perf_common.c:575-593`).

The code (from the reference commit):

```csharp
// PerformanceCommon/PerfEnv.cs
public static int? SocketBufferBytes()
{
    string? value = Environment.GetEnvironmentVariable("SOCKET_BUFFER_BYTES");
    if (string.IsNullOrEmpty(value)) return null;               // keep the client's defaults
    if (!int.TryParse(value, ..., out int bytes) || bytes < -1)
        throw new ArgumentException($"SOCKET_BUFFER_BYTES must be -1 or a byte count, got '{value}'");
    return bytes;
}

// PerfV2/V2Config.cs
if (PerfEnv.SocketBufferBytes() is int bytes)
{
    string value = Str(bytes == -1 ? 0 : bytes);                 // -1 means 0 in librdkafka
    conf["socket.send.buffer.bytes"] = value;
    conf["socket.receive.buffer.bytes"] = value;
}
```

### 4.2 The message pool is capped at 64 MiB

```
BEFORE  always 10,000 pre-built messages       (MessageGenerator.cs:41, ProducerMain.cs:40 / :44)
AFTER   min(10,000, 64 MiB / (key + value)), at least 1

   value 100 B   -> 10,000 messages (1 MB)       unchanged
   value 1 KiB   -> 10,000 messages (10 MB)      unchanged
   value 1 MB    ->     67 messages (67 MB)      was 10,000 messages = 10 GB
```

Nothing changes for our 100 B and 1 KiB tests.

### 4.3 `AUTO_OFFSET_RESET` (consumer only)

```
BEFORE  auto.offset.reset is always "latest" (V3Config.cs:122, V2Config.cs:99),
        and the consumer first reads up to the live edge
AFTER   AUTO_OFFSET_RESET=earliest -> auto.offset.reset=earliest, and the consumer skips the
        "go to the live edge" step, so it measures a backlog from its start
        not set, or "latest" -> as today
        anything else -> error "AUTO_OFFSET_RESET must be latest or earliest; got '<x>'"
```

### 4.4 `CLIENT_CONFIG_FILE` (producer and consumer)

```
file:   # comment
        check.crcs=true
        fetch.queue.backoff.ms = 10

AFTER   each line key=value is put into the client config LAST, over everything else
        (blank lines and lines starting with # or ! are skipped; "=value" is an error)
        not set -> nothing added, as today
```

### 4.5 The driver fix (the part the reference commit misses)

```rust
// rust/xtask/src/perf_cloud.rs, HARNESS_VARS, in alphabetical order
    "ASYNC",
    // The .NET consumer harnesses: read a backlog from its start.
    "AUTO_OFFSET_RESET",
    ...
    "CLIENT_VERSION",
    // The .NET harnesses: client properties merged last.
    "CLIENT_CONFIG_FILE",       // (placed in alphabetical order)
```

## 5. Decision for you: what an unset `SOCKET_BUFFER_BYTES` means

The cloud driver on this base never sets `SOCKET_BUFFER_BYTES`. It only removes it (`perf_cloud.rs:252`), and no
cloud test sets it (`tools/perf-cloud/tests.txt` has no `SOCKET`). So in the cloud, what "unset" means decides the
Rust client's socket buffers.

| | A. Unset keeps the client defaults (the reference commit) | B. Unset means -1 (like the TEMPORARY commit `f3f3842c9`) |
|---|---|---|
| Rust client in the cloud | 128 KiB / 32 KiB | operating system's size |
| librdkafka client in the cloud | 0 (operating system's size) | 0 (same) |
| Same as the C, Rust and Java harnesses | yes | no |
| Same as the master cloud runs of Stage 1 | yes | no |
| Same as the earlier cloud runs on the experiment branch | no | yes |

**Decided: A** (2026-12-25). It is the reference commit as written, it behaves like every other harness, and it keeps this
stage comparable with Stage 1 (only the base changes). The `-1` setting stays one variable away
(`SOCKET_BUFFER_BYTES=-1`) for any run that wants it.

## 6. Files that change

| File | Change |
|---|---|
| `dotnet/tests/Performance/PerformanceCommon/PerfEnv.cs` | `SocketBufferBytes()`, `ClientConfigFromFile()` |
| `dotnet/tests/Performance/PerformanceCommon/MessageGenerator.cs` | `MaxPoolBytes`, `CountFor()` |
| `dotnet/tests/Performance/PerformanceCommon/ConsumerBenchmarkConfig.cs` | `AutoOffsetReset`, `ReadsBacklog` |
| `dotnet/tests/Performance/PerformanceCommon/ConsumerBenchmark.cs` | skip the live-edge drain when reading a backlog |
| `dotnet/tests/Performance/PerfV3/V3Config.cs`, `PerfV2/V2Config.cs` | socket buffers, offset reset, config file |
| `dotnet/tests/Performance/PerfV3/ProducerMain.cs`, `PerfV2/ProducerMain.cs` | `CountFor` instead of `DefaultCount` |
| `dotnet/tests/Performance/Confluent.Kafka.PerformanceTests/HarnessSettingsTests.cs` | new, 18 cases |
| `dotnet/tests/Performance/Confluent.Kafka.PerformanceTests/PerfEngineCollection.cs` | the 3 new names in the list of variables each test resets |
| `dotnet/tests/Performance/README.md` | the four settings |
| `rust/xtask/src/perf_cloud.rs` | the 2 names in `HARNESS_VARS` |
| `dotnet/design/history/M27/P2-perf-harness-settings/PLAN.md` | this plan |

Commits: (1) this plan; (2) the cherry-pick of `1c6b9c8db`, if it applies cleanly and the Critic finds it correct
here; (3) the `HARNESS_VARS` fix. All with `git -c user.name=prashah -c user.email=prashah@confluent.io`. The Actor is
the `.NET` Actor; the `HARNESS_VARS` edit is two strings in the driver's list, not Rust core code.

## 7. Tests that cover it

| What | Test |
|---|---|
| `SocketBufferBytes` (unset, empty, -1, 0, 131072, bad values) | `HarnessSettingsTests` (3 tests, 7 cases) |
| `CountFor` (100 B, 0 B, 1 MB, key+value, 128 MiB) | `HarnessSettingsTests` (5 cases) |
| `AUTO_OFFSET_RESET` (default, earliest, bad value) | `HarnessSettingsTests` (3 tests) |
| `ClientConfigFromFile` (unset, parsing, bad line) | `HarnessSettingsTests` (3 tests) |
| The driver list covers every variable read | `cargo test -p xtask` (`harness_vars_cover_what_the_harnesses_read`) |
| Everything still compiles | build PerfV2, PerfV3, `Confluent.Kafka.PerformanceTests`, and `Confluent.Kafka.IntegrationTests` (it compiles `PerfEnv.cs` too: `Confluent.Kafka.IntegrationTests.csproj:37`) |
| Format | `dotnet format --verify-no-changes` on the four perf projects |
| Run all perf unit tests | `make -C dotnet perf-unit-test-dotnet` (`dotnet/Makefile:542-544`) |

**Not covered by a unit test:** the V2Config / V3Config mapping (for example -1 → 0 on PerfV2). The test project
references only PerformanceCommon (`Confluent.Kafka.PerformanceTests.csproj:53`), so it cannot reach those internal
classes. It is checked instead by a short local run with `SOCKET_BUFFER_BYTES=-1`, reading the
`Producer configuration:` lines the harness prints.

## 8. What could break

- A bad `SOCKET_BUFFER_BYTES`, `AUTO_OFFSET_RESET` or `CLIENT_CONFIG_FILE` now stops the harness at start with an
  error. Before, the first two were ignored.
- `CLIENT_CONFIG_FILE` overrides everything, `bootstrap.servers` and SASL included. That is on purpose, as in the C
  harness.
- `Confluent.Kafka.IntegrationTests` compiles `PerfEnv.cs`, so a compile error there would break that build too.
- Without §4.5, `cargo test -p xtask` fails (shown in §3).
- With option A, nothing changes for a cloud or local run that sets none of the new variables. Our producer tests
  (100 B, 1 KiB) build the same 10,000 messages as before.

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
(`c_preview` instead of master), plus anything this stage changes. With option A, this stage changes nothing for these
tests.
