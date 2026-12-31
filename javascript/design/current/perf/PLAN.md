<!--
Copyright 2026 Confluent Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Plan: JavaScript clients in `cargo xtask perf-cloud`

Status: built and replayed locally, 2026-12-23. Branch `dev/javascript-perf-harness`, on master `dc2e509dd`.
The decisions below were taken as recommended; "What the build found" records what changed
on the way.

## Goal

Add a `javascript` client group to the cloud performance driver, so the pipeline in
clients-releases can run the producer, transactional and consumer tests for three
JavaScript clients and compare them, as it already does for the `rust`, `python` and
`dotnet` groups:

| Arm id | Label | Client | What the harness drives |
|---|---|---|---|
| `javascript-rust` | JavaScript (Rust) | this repo's `@confluentinc/kafka-javascript` 4.x | `KafkaProducer` / `KafkaConsumer`, Java's shape |
| `javascript-librdkafka` | JavaScript (librdkafka) | `@confluentinc/kafka-javascript` 1.11.1 (librdkafka 2.16.0) | its KafkaJS-compatible API (`require('@confluentinc/kafka-javascript').KafkaJS`) |
| `javascript-kafkajs` | KafkaJS | `kafkajs` 2.2.4 | KafkaJS |

A fourth arm, `javascript-librdkafka-callback`, came later: see "The librdkafka client's
other API".

The report compares the new client with each of the other two: "Δ Rust vs librdkafka"
and "Δ Rust vs KafkaJS". librdkafka 2.16.0 is the version the Python and .NET groups'
librdkafka arms run, so the librdkafka baseline is the same in every group.

Two pull requests come out of it:

1. **This repo**: the harnesses, the driver's `javascript` group, its tests in
   `tools/perf-cloud/tests.txt` and its batches in `batches.txt`, and the docs.
2. **clients-releases**: the `javascript` group in the pipeline, the way #67 added
   `dotnet` (`tests/perf/dependencies.sh`, `tests/perf/lib.sh`, `service.yml`,
   `.semaphore/run-perf-tests-cloud.yml`).

## What the work starts from

- **The November producer harness** on the local branch `local/js-perf-tests`
  (`javascript/bench/`, about 4,300 lines). It is a port of the Python harness with the
  same environment contract, `metrics.jsonl` schema and `results.json` keys. It has a
  backend for each of the three clients, and its own test checks those keys against
  the Python source. It was written against the producer API of November and drove
  confluent-kafka-js through the node-rdkafka-style `produce()` API, not the KafkaJS
  interface. It has no consumer or transactional harness.
- **The .NET group** (#329, #369, #370 and `dotnet/design/current/PLAN-perf-cloud-dotnet.md`)
  shows every place a new group touches in the driver.
- **The harness contract** is what the Rust, C, Java, Python and .NET harnesses
  share: the environment variables, the warmup (one awaited record every 100 ms), the
  pacing, the `capped:` line, 1,000 rejected sends in a row failing the run, the
  latency histograms, CPU and RSS over the measured window only, and the
  `results.json` / `metrics.jsonl` keys. The JavaScript harnesses follow it exactly,
  so the driver, the report and `tools/performance_metrics_plot/plot_metrics.py` read
  them as they read the others.

## What earlier runs taught

From the sessions that built and ran the producer harness (November) and planned the
transactions comparison (December). Only the producer was ever run: there are no
JavaScript consumer or transaction results yet.

**confluent-kafka-js at high send rates**

- **It runs out of memory unless the harness bounds it.** Run through the
  node-rdkafka-style API, unbounded, with 100 B values, its completions fell from
  about 170k/s in the first minute to a few hundred per second after two. Average
  latency reached about 1,300 s by the end, and RSS grew from 0.4 GB to 8.7 GB. A
  60-second smoke run hides this: it showed 541,780 msg/s.
- **Why.** librdkafka's queue limits count only records still inside librdkafka. Once
  a record is acknowledged, librdkafka's thread pushes its delivery report into the
  client's C++ dispatcher, an unbounded queue, and JavaScript takes at most 100
  reports from it per event-loop turn. At max rate the reports outpace the event
  loop. A `Local: Queue full` never happened: the limit is real, but it protects the
  wrong stage.
- **The November fix was never validated.** Commit `f94a812c2` makes `send()` wait
  while too many records are sent but unacknowledged, as Java's `send()` blocks on
  `buffer.memory`, and counts the waits. You stopped the librdkafka runs 28 minutes
  later, so nothing was measured with it. This plan validates it, on the KafkaJS
  interface, with a long unbounded 100 B run, before the pull request.
- **Its KafkaJS interface does not retry a full queue.** `send()` calls `produce()`
  once per message, and `Local: Queue full` rejects that message's Promise. The
  harness sets `queue.buffering.max.kbytes` 32768 with no message cap, so the byte
  cap keeps the queue from filling. A send that is still refused is retried after
  1 ms, as the Python and .NET harnesses retry a full librdkafka queue, and counted.
- **Its KafkaJS interface changes librdkafka's defaults.** It forces
  `partitioner=murmur2_random` and `retries=5`, and hard-codes 5 s for
  `initTransactions`, `commit` and `abort`. A top-level librdkafka key wins over the
  interface's, so the first two can be set back (decision D10). The 5 s timeouts
  can't: the transactional harness retries commit and abort up to 3 times while the
  error is retriable, as the Rust, C and .NET transactional harnesses do.

**KafkaJS**

- **It has no accumulator.** `producer.send()` turns its messages into one request per
  leader at once, and it has no `linger.ms`, `batch.size` or `buffer.memory`. The
  November harness put Java's accumulator in front of it: per-partition batches,
  `linger.ms`, `buffer.memory`, `max.request.size` and at most 5 `send()`s in flight
  (decision D1).
- **It round-robins records without a key**, so a 1,000-record transaction would
  touch all 200 partitions. The accumulator picks partitions as Java does: sticky
  for null keys, murmur2 for keyed records.
- **Its idempotent producer sends one request per broker at a time.** That can't be
  equalized, so the report says it.
- **Its codecs need care.** They are the packages KafkaJS's documentation names, since
  the baseline is what its users install. npm's default `kafkajs-lz4`, 2.0.0-beta.0, fails
  to load on Node 22 ("Failed to parse URL from …/_lz4.wasm": its WebAssembly loader
  picks `fetch` once Node has it), so the harness pins 1.2.1, the last stable version.
  `@kafkajs/zstd` compresses at level 1 unless told otherwise, where Java and librdkafka
  use 3; the harness sets 3. `kafkajs-snappy` and `kafkajs-lz4` compress on the
  JavaScript thread, gzip and zstd on libuv's pool.
- **A November audit added settings that are lost from the branch**: Nagle off on
  KafkaJS's sockets, a retry budget like Java's delivery timeout, and a 10 s connect
  timeout. They can be recovered from that session's transcript (decisions D10 and
  D11).

**The new client**

- **A send callback that returns a value costs about 25%** (290k against 389k msg/s):
  the binding then waits for it as a Promise. The harness's callbacks are written as
  blocks that return nothing.
- **Sixteen transactional producers make about 290 threads**, since each producer
  has its own runtime. That is the client's design, and the report says so.

**Running locally**

- **A Docker broker distorts latency.** Its disk stalls gave a p99 floor of about 2 s
  in November. Local checks run a native KRaft broker.
- **A topic just created can refuse fetches** for a while after its leaders appear,
  which can expire idempotent batches. The warmup trickle covers it.
- **The warmup is the contract's trickle**, not load. The November local runs warmed
  up at load, which the cloud runs must not do.

**Numbers so far** (laptop, one Docker broker, 4 partitions, November): unbounded
1 kB, the new client 291k msg/s and KafkaJS 144k; 100 B, 334k and 219k; idempotent
1 kB, 145k and 107k; KafkaJS led only with gzip. They size the cluster (D5), not the
comparison.

## Making the comparison fair

The rule the other groups follow: the test sets the same settings for every client,
in each client's own keys. Where a client has no such setting, the harness gives it
the closest equivalent and says so. Unset settings keep each client's default.

### Producer

| Setting (test default) | `javascript-rust` | `javascript-librdkafka` | `javascript-kafkajs` |
|---|---|---|---|
| `linger.ms` 5 | `linger.ms` | `linger.ms` | the harness's accumulator |
| `batch.size` 1 MiB | `batch.size` | `batch.size` | the harness's accumulator |
| `max.request.size` 8 MiB | `max.request.size` | `message.max.bytes` | the accumulator's drain size |
| `buffer.memory` 32 MiB | `buffer.memory` | `queue.buffering.max.kbytes` 32768 (no message cap), plus the byte cap on unacknowledged records | the accumulator's accounting |
| allocation strategy `full` (the keyed test: `incremental`, D12) | `buffer.memory.allocation.strategy` | none: librdkafka reserves no batch | the accumulator's |
| max in flight | client default, 5 | librdkafka's default (1,000,000), as the Python librdkafka arms (the list's 1,000 is the C arm's) | 5 (harness) |
| `acks` all | `acks` | `acks` (the KafkaJS interface refuses `send({ acks })`) | `send({ acks })` |
| idempotence off | `enable.idempotence` | `enable.idempotence` | `idempotent` |
| compression none | `compression.type` | `compression.type` | `send({ compression })`, with `kafkajs-snappy`, `kafkajs-lz4` and `@kafkajs/zstd` (level 3) for the codecs KafkaJS doesn't ship |
| partitioner | the core's, CRC-32 (`consistent_random`), sticky null keys | `partitioner=consistent_random`, as the Python and .NET librdkafka arms (D10) | the accumulator: murmur2 for keys, sticky null keys |
| retries | client default | librdkafka's default (D10) | a budget like Java's delivery timeout (D10) |
| socket options | client default (no Nagle) | client default (no Nagle: `socket.nagle.disable` defaults to true) | D11 |
| how a record is sent | `await send({ record, callback })`, which resolves at the hand-over | `producer.send({ topic, messages: [m] })` per record, not awaited, with the byte cap and the queue-full retry | appended to the accumulator, which calls `send()` per drain |

confluent-kafka-js's KafkaJS interface takes librdkafka's keys at the top of its
config, beside the `kafkaJS` block, so the librdkafka arm gets the same settings under
librdkafka's names there.

### Consumer

The consumer tests read a load that the driver produces with Kafka's
`kafka-producer-perf-test.sh`, and the end-to-end latency is the receive time minus
the record's timestamp.

| Setting | `javascript-rust` | `javascript-librdkafka` | `javascript-kafkajs` |
|---|---|---|---|
| group protocol | `consumer` (KIP-848, the only one it has) | `group.protocol=consumer`, as the Python and .NET librdkafka arms | classic (KafkaJS has no KIP-848) |
| read loop | `poll(timeout)`, up to `max.poll.records` (500) | `run({ eachBatch })` with `js.consumer.max.batch.size` 500; `LIBRDKAFKA_BATCH=0` gives `eachMessage`, `N` gives batches of N | `run({ eachBatch })`, one batch per partition fetch |
| `fetch.max.wait.ms` | client default, 500 | librdkafka default, 500 | `maxWaitTimeInMs: 500` (KafkaJS defaults to 5,000) |
| `fetch.max.bytes` | 50 MiB | 50 MiB | `maxBytes` 50 MiB (KafkaJS defaults to 10 MiB) |
| `max.partition.fetch.bytes`, `fetch.min.bytes` | defaults (1 MiB, 1) | defaults | defaults (`maxBytesPerPartition` 1 MiB, `minBytes` 1) |
| offset commits | auto-commit every 5 s | auto-commit every 5 s | see decision D3 |
| start | `auto.offset.reset=latest` | `latest` | `fromBeginning: false` |
| CRC checks, isolation | client defaults (CRCs checked, read_uncommitted) | defaults (no CRC check, read_committed) | KafkaJS checks no CRC and reads committed |
| value bytes | a `Buffer` over the fetch, no copy | a copy from librdkafka | a slice of the response |

The CRC and isolation defaults stay unequal, as in the other groups' consumer tests;
the load has no transactions, so isolation changes nothing there. The librdkafka arm
sets its fetch keys in librdkafka's own names at the top of its config: the KafkaJS
interface's `maxBytes` maps to librdkafka's per-partition limit, not the total.

Two defaults would make the comparison meaningless, so the harness sets them even
though the tests run on client defaults otherwise. confluent-kafka-js's KafkaJS
interface hands `eachBatch` only 32 records at a time by default, where the other
clients poll up to 500. KafkaJS waits up to 5 s per fetch where the others wait 500 ms.

### Transactions

| | `javascript-rust` | `javascript-librdkafka` | `javascript-kafkajs` |
|---|---|---|---|
| calls | `initTransactions`, `beginTransaction`, `send`, `sendOffsetsToTransaction`, `commitTransaction`, `abortTransaction` | `producer.transaction()`, then `send`, `sendOffsets`, `commit`, `abort` (5 s each, retried) | `producer.transaction()`, then `send`, `sendOffsets`, `commit`, `abort` |
| idempotence, acks | forced on, `all` | forced | `idempotent: true`, `maxInFlightRequests: 1`, as KafkaJS's transaction docs set them |
| batching inside a transaction | the core's accumulator | librdkafka | the harness's accumulator, drained before the commit |
| EOS consumer | `KafkaConsumer` + `groupMetadata()` | its KafkaJS consumer | KafkaJS consumer, `readUncommitted: false` |
| partitions | the client's own (sticky) | the client's own (sticky) | the accumulator's (Java's sticky rule) |

The December plan proposed that the harness pick every record's partition for all
three. The other groups let each client choose, and with the accumulator choosing for
KafkaJS all three already behave like Java's sticky partitioner, so this plan keeps
each client's own. An `eos` test's source topic is filled by Kafka's
`kafka-producer-perf-test.sh` before the measurement, as the contract says, which
settles the December plan's question of how to seed it.

## The pieces

### 1. Harnesses (`javascript/bench/`)

The folder the JavaScript rules name for benchmarks. Plain CommonJS JavaScript run
with `node`, as the November harness, so a run needs no build step of its own.

- `performance_common.js`: the contract, the message shape, the histograms, the
  metrics collector and the results writer, shared by the three workloads.
- `producer_performance_test.js`, `consumer_performance_test.js` and
  `transactional_producer_performance_test.js`, one per workload, like Python's.
- `backends/`: one module per client, with a class per workload behind the small interface
  each workload's loop calls, and the KafkaJS accumulator and the EOS consumers' queue.
- `baseline/package.json`: the two baselines and KafkaJS's codecs, pinned to exact
  versions, installed into `baseline/node_modules`, never into
  `javascript/node_modules`, because the 1.x client has this package's npm name.
- Unit tests that need no broker: the contract's keys against the Python sources, the
  KafkaJS accumulator, the pacing and the histogram.
- `README.md`: how to run each harness by hand, the settings, and the fairness
  tables above.

`CLIENT_VERSION` picks the client, as in the Python harnesses: `3` for this client,
`2` for confluent-kafka-js, `kafkajs` for KafkaJS. `results.json` names the client
(`javascript-rust`, `javascript-librdkafka`, `javascript-kafkajs`, with the
`-consumer` and `-txn` suffixes the other groups use), and the driver checks it.

### 2. Driver (`rust/xtask/src/perf_cloud.rs`, `report.rs`, `live.rs`)

What #329 did for .NET:

- `Group::Javascript` and the three `Arm`s, with their ids, labels, expected client
  names, commands (`node <harness>`, `$NODE` overriding `node`), prerequisites and
  sources for the staleness check.
- `build --group javascript`: the core as the npm package ships it (the
  `release-cdylib` profile and features the .NET group uses, linked statically into
  the addon), `npm ci` and `make -C javascript build` for this client, and
  `npm install` of `bench/baseline/` for the other two. The downloads retry.
- `run_info` records the Node version and the three clients' versions.
- The environment scrub also removes `NODE_OPTIONS` and `UV_THREADPOOL_SIZE`, which
  would change one group only, as it removes the .NET runtime's settings.
- `HARNESS_VARS` and its test: the test learns the JavaScript harnesses' way of
  reading a variable and scans `javascript/bench/`.
- The report's two comparisons, the help text and the unit tests that mirror the
  .NET group's.
- A test that sets `BUFFER_MEMORY_ALLOCATION_STRATEGY` runs on every client (D12). The
  KafkaJS accumulator reads it. The librdkafka clients don't get it and run as
  without it, and the report shows `–` for them. The driver used to refuse them.

### 3. Tests and batches (`tools/perf-cloud/`)

`javascript` joins the groups of the preset tests that the other groups' batches
already run, and four batches mirror the .NET ones. The test case list this work
started from maps onto the presets like this:

| List section | Presets that cover it | Missing |
|---|---|---|
| Producer anchors | `producer-max-1kb-200p`, `producer-max-100kb-200p` | 1 kB and 100 kB into 36 partitions; the 16 kB batch rows |
| Compression | `producer-max-10kb-36p-{gzip,lz4,zstd,snappy}`, `producer-max-1kb-36p-lz4` | the list's 1 kB rows for gzip, zstd and snappy |
| Idempotence | `producer-max-1kb-36p-idempotent`, `producer-max-1kb-200p-idempotent` | 6 and 1,000 partitions |
| Transactions | `txn-max-1kb-200p-{100,1000,10000}rpt`, `txn-max-1kb-200p-1000rpt-abort50`, `txn-fixed-10k-1kb-200p` | the EOS pipeline, 36 partitions, 16 concurrent producers |
| Fixed rate, acks | `producer-fixed-10k-1kb-200p`, `producer-fixed-100k-1kb-200p`, `producer-max-1kb-200p-acks0`, `-acks1` | the 16 kB batch rows |
| Other | `producer-max-1kb-200p-key100b-incremental` (D12) | several producer instances (the contract has no setting for it); 1,000 partitions |
| Consumer | `consumer-fixed-5k-1kb-{36p,200p}`, `consumer-fixed-500-10kb-{36p,200p}`, the codec and fetch-tuned tests | rates the JavaScript clients can hold (decision D2) |

Which of the missing rows to add is decision D4.

### 4. clients-releases

As #67 for .NET:

- `dependencies.sh javascript`: the base, JRE 21 and the Kafka CLI, as the other
  groups, plus Node.js from nodejs.org at a pinned version with its SHA-256 (as
  `.semaphore/build-javascript-native.sh` pins its Node), and the compilers node-gyp
  needs.
- `lib.sh`: `javascript-*` clients make the `javascript` group, with its cluster size
  and durations (decision D5).
- `service.yml` and the pipeline file: the `javascript-*` `CLIENTS` choices and the
  four batches.

## Checking it before the pull request

The driver only runs against a SASL_SSL cluster, so the local check replays what it
does: for each test of the four JavaScript batches and each arm, the same
environment `harness_command` builds (`env_for`, `own_env`, the scrub), the same load
generator for the consumer tests, and a native KRaft broker on PLAINTEXT. Each run
has a short warmup and 2 to 3 measured minutes. Every run must:

- exit 0, with no rejected send left unretried and no failed delivery;
- write a `results.json` the driver's `Metrics::from_results` reads, with the
  expected `client`, and a `metrics.jsonl` that `plot_metrics.py` reads;
- hold a fixed rate within the driver's 95% mark, or say why it cannot;
- keep RSS flat in the unbounded runs (the confluent-kafka-js failure above), and keep
  latency from drifting across the run;
- for a consumer test, read every record the load produced in the measured window.

The local numbers are not the cloud's (one broker, replication 1, a laptop), so they
only decide the fixed rates (decision D2) and show that each arm works. The long
unbounded confluent-kafka-js run of 100 B values gets one 15-minute run, since that
was where it broke.

Then the gate in full at the branch's head: `cargo xtask format-check`, `lint`,
`lint-custom`, `make -C rust doc-check`, `make verify`, and the JavaScript lint and
tests that `make verify` runs. The CodeArtifact login decides whether the Python
build in `make verify` can run here (it returned 401 today); if it cannot, its steps
run by hand and the report says so.

## Order of work

Each group is one commit per phase, tested and reviewed once at the end of the group:

- **A. Shared code and the producer** (three backends): the November harness moved to
  master's API, with the librdkafka backend on the KafkaJS interface.
- **B. Consumer and transactional harnesses** (three backends each).
- **C. Driver, tests, batches and docs.**
- **Local check** of every batch test for all three arms, then a critic review of the
  whole branch, fixes, the gate, and the pull request.
- **clients-releases**, decision D7.

## Decisions for you

- **D1. KafkaJS producer batching.** (a) Keep the harness's Java-style accumulator in
  front of KafkaJS, so every client runs with `linger.ms` 5 and 1 MiB batches; the
  accumulator's cost counts as KafkaJS's. (b) Send fixed-size arrays per `send()`, the
  way many KafkaJS apps batch by hand. (c) One `send()` per record, KafkaJS as is.
  Recommended: (a). It is the only one where the test's settings mean the same thing
  for all three, it is already written and tested, and it is what you asked for in
  November ("a standardized config value for the KafkaJS client").
- **D2. Consumer rates.** The other groups' consumer tests run at 150k msg/s (Python)
  and 300k msg/s (.NET) of 1 kB. A JavaScript client that cannot keep up shows only a
  growing latency, and no JavaScript consumer has been measured yet. Recommended:
  measure each client's ceiling locally first, then pick one fixed high rate that all
  three hold, keep the 5k and 500-of-10-kB tests as they are, and add one unbounded
  test to show the ceilings.
- **D3. KafkaJS's commits.** With `autoCommit` on, KafkaJS awaits an offset commit
  after every batch, before the next one, whatever `autoCommitInterval` says. The
  other two commit in the background every 5 s. (a) KafkaJS as is, the way its users
  run it. (b) `autoCommit: false`, and the harness commits every 5 s, as Java's
  auto-commit does. Recommended: (b), with the README saying so.
- **D4. The list's rows the presets miss.** Recommended: add the EOS pipeline, 16
  concurrent transactional producers and the 36-partition transaction test, which the
  transactional harness can run with the settings it already has. Leave out several
  producer instances, which the contract has no setting for, and ask before adding
  the 16 kB, 6-partition and 1,000-partition rows, which no other group runs.
- **D5. Cluster size and durations.** The .NET group runs 11 CKU and 15 + 3 minutes
  per client; Python 4 to 6 CKU and 30 + 5. Recommended: 11 CKU for the batches (the
  new client reached 291k msg/s of 1 kB on a laptop, about 300 MB/s, above Python's
  4-CKU limit of 240 MB/s), and 15 + 3 minutes, which keeps each batch to 8 to 10
  hours with three arms.
- **D6. Node.js on the cloud instance.** Recommended: Node 24, the active LTS release,
  pinned with its SHA-256. The client supports 22, 24 and 26.
- **D7. The clients-releases change.** (a) Open its pull request once this one has
  merged, as its runs need master. (b) Open both together, the clients-releases one
  marked as depending on this one, and run a smoke test from this branch first.
  Recommended: (b).
- **D8. Local validation without changing the driver.** The local check replays the
  driver's environment from a scratch script. A `--security-protocol PLAINTEXT` flag
  on the driver would let anyone run it against a local broker, at the cost of a
  little more driver code. Recommended: the scratch script, and the flag only if you
  want it kept.
- **D9. Local npm access.** npm's registry here returns 401 (CodeArtifact), so the
  local check uses the baselines already installed on this machine: kafkajs 2.2.4 and
  confluent-kafka-js 1.11.0, which also runs librdkafka 2.16.0. The pull request pins
  1.11.1, which the cloud installs. A refreshed CodeArtifact login would let the local
  check use 1.11.1 too.
- **D10. The two baselines' own overrides.** confluent-kafka-js's KafkaJS interface
  forces `murmur2_random` and 5 retries, and KafkaJS gives up after 5 retries within
  about 10 s with a 1 s connect timeout, where Java retries for 120 s. A short broker
  hiccup in a 15-minute run would then fail one arm and not the others. Recommended:
  give confluent-kafka-js librdkafka's own defaults back (`consistent_random`, which
  the Python and .NET librdkafka arms also use, and librdkafka's retries), and give
  KafkaJS a retry budget of about 120 s and a 10 s connect timeout, as the November
  audit did. None of this changes a healthy run's numbers.
- **D11. Nagle.** The new client turns Nagle off, as Java does, and so does librdkafka
  (`socket.nagle.disable` defaults to true). KafkaJS leaves it on: Node's sockets keep
  it unless told otherwise. (a) Each client's default, as the other groups. (b) Nagle
  off for KafkaJS too, with `setNoDelay` in the harness's socket factory, as the
  November audit did. Recommended: (a); the report says so. Kafka clients write each
  request in one piece, so the difference should be small.
- **D12. The keyed test's buffer allocation.** Under `full`, the default of this client
  and of Java's, every open batch reserves the whole 1 MiB `batch.size`. In the keyed
  test, 32 MiB then holds 32 open batches for 200 partitions, so this client and the
  KafkaJS accumulator wait for memory while librdkafka, which reserves no batch, keeps
  sending. Decided on 23 December: the group's batch runs the keyed test on
  `incremental` (`producer-max-1kb-200p-key100b-incremental`) on all three clients.
  This client and the KafkaJS accumulator reserve 16 KiB chunks as a batch grows, and
  librdkafka runs as before. The `full` test stays in the group as the control, out of
  the batch. The other groups' batches still run `full`.

## What the build found

- **confluent-kafka-js needs no override to run on librdkafka's defaults.** Its `Kafka` class
  always passes the producer a `kafkaJS` object, empty when the configuration has none, and
  an empty one skips every KafkaJS default (`murmur2_random`, 5 retries). The backend gives
  librdkafka's keys at the top of its configuration and no `kafkaJS` block (D10), and sets
  `partitioner=consistent_random` explicitly, as the Python harness does.
- **The bound on its outstanding records wakes per batch.** Waking the sending loop on every
  delivery report cost a Promise per record (3.5 million waits in a 10 s run). It now resumes
  once a batch's worth of `buffer.memory` is free, as Java's `BufferPool` wakes a blocked
  `send()`: 3,406 waits, and 345k msg/s where it gave 321k.
- **The EOS consumers of the KafkaJS API read one partition at a time.** `run({ eachBatch })`
  hands over one partition's batch, so their transactions held about 500 records where the
  Rust-core client's poll gave 1,000. The queue between `run()` and the transactional loop
  (`backends/batch_queue.js`) now holds up to a poll's worth from any partitions, as a Java
  consumer's fetch buffer does: 10.0 transactions/s at 10k msg/s for all three.
- **KafkaJS's transactions send one drain per broker at a time**, as its documentation's
  `maxInFlightRequests: 1` asks.
- **Two transactional differences belong to the clients**, and the README says so:
  librdkafka's commit waits for `linger.ms` (about 12 ms a transaction locally, 4 ms with
  `linger.ms` 0, 1 ms for the Rust-core client); and KafkaJS meets
  `CONCURRENT_TRANSACTIONS` on `AddPartitionsToTxn` while the coordinator writes the last
  transaction's markers, then retries after its backoff. The Rust-core client uses
  transactions v2 (KIP-890), as Java's does, and sends no `AddPartitionsToTxn`.
- **D2:** all three consumers held 150k and 300k msg/s of 1 KiB into 36 partitions locally,
  so the javascript group runs the .NET group's consumer rates, and `consumer-max-1kb-200p`
  shows the ceilings. On the cloud's machine the librdkafka client does not hold 300k (see
  "What the full cloud runs found"), so four tests run at 100k.
- **D4:** three tests are new, for the javascript group only: the EOS pipeline at 10k msg/s
  with 1,000 records a transaction (`eos` needs a rate), 16 transactional producers, and 36
  partitions. The 16 KiB batch rows, idempotence at 6 and 1,000 partitions, several producer
  instances and the 1,000-partition producer are not added: no other group runs them.
- **D6:** Node.js 22.23.4, from nodejs.org, checked against its SHA-256. It was 24.24.0
  until the first cloud run (see "What the first cloud run found").
- **The harnesses' tests** run with Node's own test runner (`make -C javascript test-bench`,
  from the root's `test-javascript-unit`), and the formatter now covers `bench/`.

## What the review found

A read-only review of the five commits (2 must fix, 6 should fix, 13 notes) held up on every
point checked. Fixed:

- **The KafkaJS consumers registered no codec**, so the lz4, zstd and snappy consumer tests
  could not read their load: both now register all three.
- **The Rust-core consumer called `assignment()` after every poll**, a cost the other arms
  did not pay; it stops asking once assigned.
- **KafkaJS's aborts were free because of the accumulator**, which dropped the queued records
  before `txn.abort()`, so KafkaJS never added a partition nor sent EndTxn. An abort now
  flushes first, as a KafkaJS app's records go out with `send()` before it can abort.
- **The accumulator drained per producer, where Java drains per broker.** It now reads the
  leaders, sends each ready leader its own `send()` of at most `max.request.size` with the
  first batch of each of its partitions (ready or not, from Java's per-node drain index), and
  counts `max.in.flight` per leader. The sticky partitioner switches as KIP-794 does (at
  `batch.size` once the last batch is full or drained, else at twice `batch.size`, to any
  partition), where it switched at `batch.size` and left a one-record batch behind each run.
- **The KafkaJS consumers had 5 retries, not 120, and ignored `CRASH`.** They get the
  producer's retries, a crash KafkaJS does not restart fails the run, and restarts are
  counted (`consumer_restarts`).
- **The metrics collector could write windows of microseconds** after an event-loop stall,
  each counted as a full window in the CPU average; a tick less than half a window away is
  now skipped.
- **The environment scrub kept the logging switches** that slow one client alone
  (`NODE_DEBUG`, `KAFKAJS_LOG_LEVEL`, `KAFKAJS_DEBUG_*`).
- Notes fixed: a hung `start()` no longer outlives the consumer's join timeout; the topic
  helper takes its arguments on stdin, not argv; the consumer writes a last metrics line
  with `measurement_end_ms`; the librdkafka backends retry a queue-full record only while
  open, and the transactional one waits for its retries before a control call; the
  Rust-core transactional backend reads each record's outcome at once (`getNow`) after a
  commit, not through two Promises; two comments.

Documented rather than changed: KafkaJS's per-partition grouping copies the partition's
array per message (about 0.5 µs a record at 1,000 records a partition against 0.2 µs at
100), and the two KafkaJS-API consumers take the latency clock once per `eachBatch`, one
partition's share of a fetch, where Python takes it once per poll. Not covered by any local
check: SASL_SSL, which the cloud smoke run covers.

## What the replay found

Every test of the four batches ran on all three clients against a local PLAINTEXT
broker, 30 s of warmup and 120 s measured, as `cargo xtask perf-cloud run` would run
them (a script replays its environment, topics, load and checks). Another session's
Docker load cut some of the first runs by up to a third, so each run then waited for
a quiet machine and recorded that load; the affected runs were repeated. All 117 runs
pass. The replay found three harness faults, fixed and rerun:

- **KafkaJS's `acks=0` counted records still in Node's socket buffer.** KafkaJS
  resolves an `acks=0` `send()` when it calls `socket.write()`, so the accumulator freed
  the memory at once: 195k msg/s reported while RSS grew by 700 MiB in 40 s. A drain now
  completes once its broker's sockets have written it, as Java's does: 145k msg/s, RSS
  flat.
- **The KafkaJS accumulator drained as soon as an append waited for memory.** Java's
  sender is not woken by a blocked `send()`. In the keyed test (1 MiB batches over 200
  partitions, 32 MiB of buffer) that gave KafkaJS 55k msg/s against the Rust-core
  client's 6.5k; now 6.7k, and the 100 KiB test is back at its pre-review rate.
- **`kafkajs-lz4` does not last a run.** Its 2.0.0-beta.0 leaks WebAssembly memory on
  every decompression and the KafkaJS consumer of the lz4 load aborted after two
  minutes; its 1.2.1 was taken to read about 40 MB/s, so the codec became `lz4-napi`'s
  frames. 1.2.1 does hold that load, and the harness uses it since (see "What the full
  cloud runs found").

The reinstall also brought confluent-kafka-js to its pin, 1.11.1: the replay's
librdkafka runs used 1.11.0. A 15-minute run of its worst memory case (100 B records,
unbounded) held 308k msg/s with RSS flat at 2.6 GB, so the bound on its outstanding
records holds over a cloud-length run.

What the replay showed of the clients themselves, for the report's readers:

- KafkaJS gzips and zstd-compresses on libuv's thread pool, so locally its gzip
  producer outran both other clients; librdkafka compresses and decompresses on the
  thread of the broker, so against one local broker its gzip consumer read half the
  load on one full thread (a cluster gives it a thread per broker).
- librdkafka's transactional commit waits for `linger.ms`, about 12 ms, which caps it
  near 77 transactions a second with 100 or 1,000 records each.
- The keyed test collapses under the `full` strategy for the Rust-core client and for
  KafkaJS's Java accumulator, as it does in the other groups; librdkafka reserves no
  batch. Under `incremental` (D12), run on 23 December at the same 30 + 120 s, the
  Rust-core client sent 179,312 msg/s, KafkaJS 112,301 and librdkafka 215,091, against
  6,504, 6,685 and 225,808 under `full`. The Rust-core client failed 6 of its 21.7
  million records ("Failed to append a record … within max.block.ms. The append kept
  retrying because concurrent appends changed the state it read."), so its run failed:
  KAFKA-21470, which Java's producer has too, and which the core takes when Java
  fixes it.
- The Rust-core consumer kept every fixed rate, but at 300k msg/s of 1 KiB into 200
  partitions its p50 was 61 ms, against 11 ms for librdkafka and 24 ms for KafkaJS,
  and unbounded it read 290k msg/s at 61% CPU where librdkafka read 423k at 168%: its
  poll path waits rather than works. Worth a look in the client, outside this work.
- KafkaJS's zstd consumer fell behind the 15k msg/s of 10 KiB load at 325% CPU, the
  per-batch cost of `@kafkajs/zstd` on the load generator's small batches.

## What the first cloud run found

The group's first run of the pipeline (24 December, Node.js 24.24.0 on Linux) stopped
in the build, at the baselines' `npm install`: `@kafkajs/zstd`'s addon, `cppzst`, pins
`-std=c++11` on Linux, too old for the V8 headers of Node 22 and later. The replay
missed it because macOS does not use that pin. The driver now installs the baselines
with `CXXFLAGS=-std=gnu++20`, which comes after an addon's own flags.

Compiled that way, `cppzst` still cannot compress on Node 24. It miscounts the memory it
reports to V8, and Node 24's V8 aborts the process when the count goes below zero: three
of four 20 s runs that compressed 1 MiB batches died, on Linux and on macOS. On Node
22.23.4 on Linux, 40 s of the same (78,000 batches) and 40 s of decompressing ran clean.

KafkaJS is measured with the zstd package its users install, so the group runs on Node 22,
for all three clients (D6). Node's own zstd would have worked on Node 24, but nobody runs
KafkaJS on it.

To find what else the first run would meet, each client also ran a producer, a consumer,
transactions and EOS against a local SASL_SSL broker, with the driver's environment, and
passed. The cloud's own certificates are the part left to the cloud run.

## What the full cloud runs found

The four batches ran on 24 December: 8 CKU, 30 minutes measured, 3 of warmup, with the
KafkaJS client of `javascript-producer-2` in a run of its own. 114 of the 117 client runs
passed. Five faults were the harness's, each checked against three local brokers:

- **The older clients' producer latency was the harness's.** The sending loop gave the event
  loop a turn every 1,000 sends, and confluent-kafka-js hands over at most 100 delivery
  reports a turn, so the reports waited behind the loop until 32 MiB of records were
  outstanding: 210 ms at 1 KiB and 2.4 s at 100 B, just 32 MiB divided by the throughput.
  A turn every 100 sends is not enough. It takes away as many reports as it adds, so in a
  40 s run the latency was 14 ms until the first pause of the loop and 92 ms from there to
  the end. With a turn every 50 the pile drains: after a pause of 300 ms the latency is back
  at 8 ms within 2 s, at the same throughput. KafkaJS has no such limit and recovers at 100,
  where its average falls from 28 to 16 ms at 1 KiB. At 10k msg/s, and with gzip, neither
  client changes.
- **KafkaJS's transactions got no turn at all while the harness filled them**, so a full
  batch waited for the transaction's last record. With a turn every 100 it is 12% faster with
  10,000 records a transaction, on average over three pairs of runs, and with 16 producers its
  latency falls from 91 to 55 ms. With 1,000 records or fewer a transaction is one batch, which waits for
  the commit either way.
- **KafkaJS's lz4 was not its own.** The harness used `lz4-napi` for it, and the baseline is
  to be what KafkaJS's users install. With `kafkajs-lz4` 1.2.1 KafkaJS writes 4 to 5% slower in
  the cloud, and reads the lz4 consumer load at the same latency for 83% of a core against
  103%. So the lz4 tests ran again, `consumer-fixed-15k-10kb-36p-lz4` among them.
- **librdkafka's aborts failed the run** (`txn-max-1kb-200p-1000rpt-abort50`). An abort right
  after the sends met the coordinator still writing the last transaction's markers; librdkafka
  ends the transaction all the same, and `INVALID_TXN_STATE` is fatal to it. Four runs of four
  failed that way locally, and three of three passed once the harness flushed before an abort.
- **KafkaJS's EOS run failed on 6 transactions of 18,000.** It does not retry
  `AddOffsetsToTxn` on `CONCURRENT_TRANSACTIONS`, and the harness made the call 3 times within
  milliseconds. It now waits as KafkaJS's own retries do.

The third client run that failed is this client's keyed one, which waits for the fix of
KAFKA-21470.

The review of the harness then found faults that no failed run had shown:

- **KafkaJS's consumer could count records twice.** When it joins its group again, after a lost
  session or a restart, it reads on from its last commit, up to 5 s back. It seems to have
  happened once in the cloud, in `consumer-fixed-300k-1kb-200p`: KafkaJS read 301,035 msg/s of
  a load of 300,000, with a p99.9 of 4.3 s. Frozen past its session on three local brokers, it
  read 51,924 msg/s of a load of 50,000. The harness now leaves out what is read again, which
  gives 50,001, and the report's Status says `(1 rejoin)`.
- **A librdkafka transaction could lose its last record**, when that one alone met a full queue:
  the commit went ahead before its refusal was known. With a queue that takes 99 of a
  transaction's 100 records, all 40 transactions lost one, and now none does. The cloud tests'
  transactions are well under the queue's 32 MiB, so their numbers stand.
- **Records could go missing without failing the run**: in a timed producer test whose
  completions did not all come, and with KafkaJS at acks=0 when a connection closed before Node
  had written them. Both now fail it.

Some results show the cluster or the machine, not the clients:

- **100 KiB, lz4, snappy and zstd producers reached the ingress of 8 CKU** (480 MB/s): this
  client and librdkafka in the first three, librdkafka alone with zstd. The report cannot tell
  in a compressed test. The group's default is 11 CKU; these four need more, such as 16.
- **Two runs of a batch are two machines.** The one that ran this client and librdkafka in
  `javascript-producer-2` was 10 to 20% slower than the others: acks=0 came out below the
  acks=1 of `javascript-producer-1`. A test's clients belong in one run.

And some are the clients' own: this client's gzip runs on the one JavaScript thread, as Java's
runs on the sending thread (7k msg/s of 10 KiB, against librdkafka's 47k on its broker
threads); the librdkafka client's KafkaJS API reads at most 124k to 197k msg/s, so at 300k its
latency is its backlog's; and its reads wait for a 1 ms gap in the records.

The numbers that do not stand run again as `javascript-rerun-1` to `-7`, with four new
consumer tests at 100k msg/s: 21 tests in seven batches, so that the runs, started together,
end soonest.

## Records that are already there

A teammate's local benchmark had this client's consumer next to KafkaJS's in CPU per record,
where the cloud runs have it well above. Both hold. His reads a stored topic at full speed, so
a fetch brings about 11,000 records; the cloud tests read records as they are produced, from
24 brokers, where a fetch brings about 30 (measured on 24 local ones at 100k msg/s). Each
fetch costs this client about 0.25 ms of CPU whatever it brings.

So the group gets the case it lacked: `consumer-prefilled-1kb-200p`, `consumer-max-1kb-200p` on
a topic the driver fills before each client starts. It has a batch of its own,
`consume-prefilled-records`, to run alone. `bench/README.md` ("A prefilled topic") says how it
stays comparable with the live test, and why the topic holds 61 GB. The other groups can
have it once their harnesses read `PREFILLED_END_OFFSETS`; until then the driver refuses it for
them.

In the cloud (28 December, 8 CKU) this client read 376k msg/s, librdkafka 184k and KafkaJS 434k,
as they do from the live load: those are the clients' own limits on that machine. His KafkaJS
number, 1.35M msg/s, is still three times as high, and about half of that is the size of the
records. His have 256 bytes. In his setup KafkaJS reads 1.33M of those a second but only 585k of
1 KiB, as its one JavaScript thread also reads and copies every byte. The rest is mostly the
machine, whose cores are half as fast as his laptop's. This client reads the network on a thread
of its own, and on 24 local brokers its rate hardly moved with the size (about 890k and 820k).

So the batch now runs `consumer-prefilled-256b-200p`: the same test with 256-byte values, for a
number to set beside his.

## The librdkafka client's other API

The librdkafka arm drives the KafkaJS API of `@confluentinc/kafka-javascript`, the one its README
gives new users. The package's callback-based API, node-rdkafka's, is the layer below it, and it is
much the faster of the two. On a laptop, against 24 local brokers with TLS and 200 partitions, the
producer sent 448k msg/s of 1 KiB through it and 272k through the KafkaJS API, and the consumer,
at 100k msg/s, had each record 2 ms after it was produced (p50) against 10 ms. A baseline of the
KafkaJS API alone therefore shows that layer's cost, not what librdkafka does in Node.js.

So the group has a fourth arm, `javascript-librdkafka-callback` (`CLIENT_VERSION=2-callback`), on
the settings of the third. `bench/README.md` ("The callback API") says how it calls the API and why
it reads in two ways. The batches `javascript-callback-1` to `-5` are every test the other three
were compared on, the 100 KiB and 500 KiB ones that had only run from their settings included. They
are for this arm alone; a run beside `javascript-rust` takes twice as long and shares its machine.

## Not in scope

- Several producer instances in one test, and Node versions other than the one D6
  picks.
- Changing the client itself. A problem the runs find in the client goes to you, as
  its own item.
