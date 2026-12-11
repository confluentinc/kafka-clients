# consumer-perf — E2E latency / CPU / memory benchmark

A small, self-contained benchmark for the Rust Kafka consumer that measures
**end-to-end latency** (`consume_time − record.timestamp()`) under a **live
producer** running at a **fixed throughput**, while sampling the consumer
process's **CPU and RSS** at a regular interval.

## What it does

1. Creates the topic with the admin client (`--partitions`, `retention.ms`,
   `segment.bytes`), unless `--no-create-topic`; an existing topic is kept.
2. Subscribes with `auto.offset.reset=latest` (KIP-848 `group.protocol=consumer`),
   so it only sees **new** records — the e2e latency reflects produce→consume
   delay, not the age of a disk backlog.
3. Waits until partitions are **assigned** (KIP-848 cold-join can take tens of
   seconds) before doing anything else.
4. **Then** starts the load: a child process, the benchmark run again with the
   hidden `--load-only` flag, producing with the Rust client's
   `KafkaProducer` (`acks=1`, `--compression-type`, `--message-size` values)
   at the requested fixed throughput. Consumer-first ordering is guaranteed
   because the load starts only after assignment. The load runs outside the
   measured process, so the CPU and RSS samples, and `--peak`, are the
   consumer's alone. The benchmark stops the child when it has measured
   (SIGTERM, then SIGKILL after 5 s), on an error too; the child also exits
   when the benchmark dies, at the end of its stdin, a pipe from the
   benchmark.
5. Polls in a tight loop, recording each record's latency into a fixed-bucket
   **streaming histogram** (1 ms buckets, 0–600 s; allocated once, zeroed, so
   only the buckets written are ever resident; **no per-record allocation**).
   Key/value bytes are never copied: the client's `BytesDeserializer` hands
   the application each key and value as a `Bytes` slice of the fetch buffer.
   With `DO_VERIFY=True` (the default) the per-record loop also reads them,
   inside the timed loop: it counts the bits set in every byte of the key and
   value (a missing key or value counts as no bytes) and checks the partition
   is not negative, for every polled record, warmup included — the same work
   the .NET harness's `PolledRecordVerifier`, `compare/librdkafka_e2e.c` and
   `compare/JavaE2E.java` do. The summary then prints
   `Verified records:  <n> polled  (bits set: <ones>, failed: <failed>)`, the
   `--results-file` JSON gains a `verify` object (`records`, `ones`,
   `failed`), and a negative partition prints a `FAIL:` line and exits
   non-zero.
6. Every `--interval` seconds: samples CPU% + RSS, prints a line, and appends a
   JSONL metric record; resets the per-interval histogram in place, clearing
   only the buckets it wrote.
7. After `--duration` seconds of measurement, stops the load process
   (dropping the records it still holds), writes the
   final summary and results, and only then closes the consumer: a close
   error is printed as a warning and changes neither the results nor the exit
   status.

Warmup messages are consumed but excluded from measurement (connection ramp,
cache warm-up).

## Prerequisites

- A Kafka broker on `localhost:9092` (override with `--bootstrap`). Nothing
  else: the topic and the load come from the Rust client itself.

## Usage

Run the commands below from `rust/`, the Cargo workspace root: that is where
`rust-toolchain.toml` and the workspace `Cargo.toml` are picked up, and the
default `--results-dir` resolves to `rust/consumer-perf/results`.

```sh
# Defaults: localhost:9092, topic consumer-perf-bench, 50k msg/s, 60s, 1KiB
cargo run -p consumer-perf --release

# 200k msg/s for 2 minutes, 2KiB records, 12 partitions
cargo run -p consumer-perf --release -- \
    --throughput 200000 --duration 120 --message-size 2048 --partitions 12

# Sweep a few rates (each run is one fixed throughput)
for r in 5000 50000 200000; do
  cargo run -p consumer-perf --release -- --throughput "$r" --duration 90
done

# Drive the producer yourself (e.g. to compare clients on one stream)
cargo run -p consumer-perf --release -- --no-produce --throughput 50000
```

Always build/run with `--release` for representative numbers.

### Remote runs (EC2 / bare metal)

`tools/deploy_and_run_perf/deploy_and_run_perf.py` deploys, builds, and runs
this harness — and the `compare/` librdkafka and Java arms — on a remote
Debian/Ubuntu host over SSH, then copies the results back:

```sh
python3 tools/deploy_and_run_perf/deploy_and_run_perf.py user@host \
    --test rust-consumer --env-file ../consumer.env --results-dir ./perf-results
# Same .env, other clients: --test librdkafka-consumer / java-consumer /
# python-consumer. Configure BOOTSTRAP_SERVERS, TOPIC_NAME, THROUGHPUT,
# TEST_DURATION_SECONDS, VALUE_SIZE, PARTITIONS, WARMUP_MESSAGES,
# INTERVAL_SECONDS, COMPRESSION_TYPE (optional), DO_VERIFY (optional, default
# True) in the .env; EXTRA_CONSUMER_ARGS
# passes harness-specific flags (e.g. --peak, fetch tuning, --client-config)
# through verbatim.
```

### Options

| flag | default | meaning |
|---|---|---|
| `-b, --bootstrap` | `localhost:9092` | bootstrap servers |
| `-t, --topic` | `consumer-perf-bench` | topic |
| `-g, --group-id` | `consumer-perf-<ts>` | consumer group (fresh per run) |
| `-r, --throughput` | `50000` | producer target msg/s (fixed) |
| `-d, --duration` | `60` | measurement window (s), after warmup |
| `--message-size` | `1024` | producer record size (bytes) |
| `--partitions` | `8` | partitions when creating the topic |
| `-w, --warmup-messages` | `5000` | records skipped before measuring (`0` for none) |
| `--interval` | `5` | metric reporting interval (s) |
| `--poll-timeout-ms` | `500` | `poll()` timeout |
| `--join-timeout` | `120` | max wait (s) for partition assignment |
| `--offset-reset` | `latest` | `latest` (live) or `earliest` (drains backlog) |
| `--results-dir` | `consumer-perf/results` | output directory |
| `--results-file` | (none) | also write the summary there in the `cargo xtask perf-cloud` `results.json` format, when records were measured |
| `--no-produce` | (off) | don't launch a producer |
| `--no-create-topic` | (off) | don't create/verify the topic |
| `--peak` | (off) | run the producer unbounded; saturates the consumer, so latency becomes backlog age |
| `--retention-ms` | `3600000` | topic `retention.ms` at create time (bounds disk under `--peak`) |
| `--num-records` | throughput × (duration + 30) + warmup | records the load produces at most |
| `--fetch-min-bytes` | (client default, 1) | consumer `fetch.min.bytes` |
| `--fetch-max-wait-ms` | (client default, 500) | consumer `fetch.max.wait.ms` |
| `--max-partition-fetch-bytes` | (client default, 1 MiB) | consumer `max.partition.fetch.bytes` |
| `--fetch-max-bytes` | (client default, 50 MiB) | consumer `fetch.max.bytes` |
| `--max-poll-records` | (client default, 500) | consumer `max.poll.records` |
| `--compression-type` | (producer default) | producer `compression.type`: `none` / `gzip` / `snappy` / `lz4` / `zstd` |
| `--client-config` | (none) | Kafka client properties file (e.g. SASL_SSL credentials): merged into the consumer, admin client and load producer configs |
| `--p99-limit-ms` | `0` (off) | fail the run (exit 1) when the measured p99 latency exceeds it |
| `-v, --verbose` | (off) | log every poll (record counts / heartbeats) |

Environment:

| variable | default | meaning |
|---|---|---|
| `DO_VERIFY` | `True` | read every polled key and value (bits set) and check its partition; on only for exactly `True` (also read by `compare/librdkafka_e2e.c` and `compare/JavaE2E.java`) |

`--selftest-cpu` runs a standalone CPU/RSS sampler check (burns CPU, prints
readings) and exits — useful to confirm the `sysinfo` sampler works on your
platform.

> **Note on `--offset-reset`:** `latest` measures genuine live e2e latency.
> `earliest` drains any existing backlog first, so its reported latency is the
> *age of the backlog* (often large/clamped), not client processing latency —
> use it only to verify the consume path, not for latency numbers.

## Output

Each run writes to `consumer-perf/results/<group-id>/`, relative to the
current directory (so `rust/consumer-perf/results/` when run from `rust/`,
git-ignored):

- `config.json` — the run parameters.
- `metrics.jsonl` — one `{"type":"interval", ...}` line per interval plus a
  final `{"type":"summary", ...}` line.
- `summary.md` — human-readable final table.

### Metric schema (JSONL)

Interval line:

```json
{"type":"interval","idx":0,"elapsed_s":5.0,"interval_s":5.0,"msgs":250000,
 "throughput_msg_s":50000.0,"lat_avg_ms":6.4,"lat_p50_ms":6,"lat_p99_ms":12,
 "lat_p999_ms":31,"lat_max_ms":210,"cpu_pct":31.5,"rss_mb":42.1}
```

Summary line (`"client":"rust"`; the librdkafka and Java arms in `compare/`
print a summary line in the same shape with their own `client`, see below):

```json
{"type":"summary","client":"rust","messages":3000000,"duration_s":60.0,
 "throughput_msg_s":50000.0,"throughput_mib_s":48.8,"lat_min_ms":2,
 "lat_avg_ms":6.5,"lat_stddev_ms":2.1,"lat_p50_ms":6,"lat_p90_ms":8,
 "lat_p95_ms":9,"lat_p99_ms":12,"lat_p999_ms":32,"lat_max_ms":252,
 "cpu_avg_pct":31.5,"cpu_min_pct":28.0,"cpu_max_pct":35.2,"rss_avg_mb":42.1,
 "rss_min_mb":40.3,"rss_max_mb":43.0,"rpp_n":120000,"rpp_min":1,
 "rpp_mean":25.00,"rpp_p50":24,"rpp_p99":61,"rpp_max":500}
```

## Debugging the client (logging)

The client logs through the `log` facade (rich coverage of the
join / heartbeat / coordinator / fetch paths), and this binary installs
`env_logger`, so set `RUST_LOG` to see it. With `RUST_LOG` unset it defaults to
`warn`.

```sh
# All client logs at debug (verbose — includes the per-event-loop network spam)
RUST_LOG=confluent_kafka=debug cargo run -p consumer-perf --release -- ...

# Focused on the join: coordinator discovery + membership state machine,
# while silencing the high-volume "Node is not ready" delegate spam
RUST_LOG=confluent_kafka=debug,confluent_kafka::consumer::internals::network_client_delegate=info \
  cargo run -p consumer-perf --release -- ...

# Just the membership/heartbeat/coordinator managers at trace
RUST_LOG=confluent_kafka::consumer::internals::consumer_membership_manager=trace,\
confluent_kafka::consumer::internals::coordinator_request_manager=debug,\
confluent_kafka::consumer::internals::consumer_heartbeat_request_manager=debug \
  cargo run -p consumer-perf --release -- ...
```

Key targets for the slow/stuck-join investigation:

| target | what it tells you |
|---|---|
| `…::coordinator_request_manager` | FindCoordinator success/failure, coordinator discovery |
| `…::abstract_membership_manager` | member state transitions (UNSUBSCRIBED→JOINING→…) |
| `…::consumer_heartbeat_request_manager` | heartbeat send/receive, assignment delivery |
| `…::network_client_delegate` | connection readiness ("Node is not ready") — **noisy** |
| `confluent_kafka::network_client` | connection initiation, disconnects |

> When the join stalls, the tell-tale signature is a `FindCoordinator …
> server disconnected before a response was received` followed by
> `network_client_delegate` repeating `Node is not ready … FindCoordinator`
> indefinitely — the bootstrap connection is not re-established and the member
> never leaves `JOINING`.

## Notes & caveats

- **Shared clock**: e2e latency assumes producer and consumer share a wall
  clock. Running both on one host (the default) satisfies this; cross-host runs
  need NTP-tight clocks. The topic must use `CreateTime` timestamps (Kafka
  default), not `LogAppendTime`.
- **CPU%** is reported as percent of a single core (may exceed 100% under
  multi-core load), matching the Java MXBean-style measurement.
- **Fetch tuning**: by default this benchmark uses the client defaults
  (`fetch.min.bytes=1`, `max.poll.records=500`), which favor low latency —
  appropriate for an e2e latency test. The fetch flags (`--fetch-min-bytes`,
  `--fetch-max-wait-ms`, `--max-partition-fetch-bytes`, `--fetch-max-bytes`,
  `--max-poll-records`) override them, e.g. to tune for throughput.
- **Pick a rate below saturation**: at rates the consumer cannot keep up with,
  latency grows without bound (queue buildup) — that is a real signal, but make
  sure you are measuring steady state, not catch-up.
- **librdkafka / Java arms**: `compare/librdkafka_e2e.c` (the native
  librdkafka C consumer) and `compare/JavaE2E.java` (the Java kafka-clients
  consumer) use the same methodology, print a summary line in the same shape
  (`client` `librdkafka-c` / `java`) and, with `--results-file`, write the
  same `results.json`. Both read `DO_VERIFY` as this harness does and verify
  every polled record the same way; the Java arm takes each key and value as a
  `ByteBuffer` over the fetch buffer (`ByteBufferDeserializer`), never a copy.
  `deploy_and_run_perf.py` (`--test librdkafka-consumer` /
  `java-consumer`) and `cargo xtask perf-cloud` build and run them next to this
  harness.
