// Copyright 2025 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! End-to-end latency / CPU / memory benchmark for the Rust Kafka consumer.
//!
//! Methodology (see `design/current/consumer-perf-benchmark-analysis.md`):
//!
//!   1. Start the consumer with `auto.offset.reset=latest` so it only ever
//!      sees *new* records — the e2e latency `now - record.timestamp()` then
//!      reflects produce→consume delay, not the age of a disk backlog.
//!   2. Wait until the consumer has joined the group and been assigned
//!      partitions (KIP-848 cold-join can take tens of seconds).
//!   3. *Then* start the load: a child process, this binary run again with
//!      the hidden `--load-only` flag, producing with the Rust client's
//!      `KafkaProducer` at a **fixed** throughput (not `--peak`) so latency
//!      reflects steady state. The load runs outside the measured process, so
//!      the CPU and RSS samples, and `--peak`, are the consumer's alone. The
//!      child exits when the parent stops it (SIGTERM, SIGKILL after a grace
//!      period) or dies (its stdin, a pipe from the parent, reaches end of
//!      file; on Linux also `PR_SET_PDEATHSIG`). The topic is created
//!      beforehand with the admin client.
//!   4. Poll in a tight loop, recording each record's e2e latency into a
//!      fixed-bucket streaming histogram (O(1) memory, no per-record alloc).
//!   5. Every `--interval` seconds, sample the consumer process's CPU% and RSS
//!      and emit a JSONL metric line; reset the per-interval histogram.
//!   6. Stop after `--duration` seconds of measurement and print + persist a
//!      final summary (overall percentiles).
//!
//! The key and value reach the application as the client's zero-copy
//! `BytesDeserializer` output: each `Bytes` is the record's slice of the fetch
//! buffer, never a copy. With `DO_VERIFY=True` (the default) the per-record
//! loop also reads every byte of the key and value, counting the bits set, and
//! checks the partition is not negative, as the .NET harness's
//! `PolledRecordVerifier` does; every polled record is verified, warmup
//! included. A record with a negative partition fails the run.
//!
//! Run, e.g.:
//!
//! ```sh
//! cargo run -p consumer-perf --release -- \
//!     --topic consumer-perf-bench --throughput 50000 --duration 120
//! ```

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use confluent_kafka::admin::{AdminClient, AdminClientConfig, CreateTopicsOptions, NewTopic};
use confluent_kafka::common::serialization::{ByteArraySerializer, BytesDeserializer};
use confluent_kafka::consumer::{Consumer, ConsumerConfig, KafkaConsumer};
use confluent_kafka::producer::{KafkaProducer, ProducerConfig, ProducerRecord};
#[cfg(not(target_os = "linux"))]
use sysinfo::{MINIMUM_CPU_UPDATE_INTERVAL, Pid, ProcessesToUpdate, System};

/// The bits set in `data`, reading each of its bytes once: eight bytes at a
/// time, then the remainder. The same count as the .NET harness's
/// `PolledRecordVerifier.CountOnes`.
fn count_ones(data: &[u8]) -> u64 {
    let (words, remainder) = data.as_chunks::<8>();
    let mut ones: u64 = 0;
    for &word in words {
        ones += u64::from(u64::from_ne_bytes(word).count_ones());
    }
    for &rest in remainder {
        ones += u64::from(rest.count_ones());
    }
    ones
}

/// What the harness does with each polled record under `DO_VERIFY=True`, the
/// same for every client: it reads every byte of the key and of the value,
/// counting the bits set, and checks that the partition is not negative. It
/// covers every record polled, the warmup's included.
#[derive(Default)]
struct PolledRecordVerifier {
    /// The records verified.
    records: u64,
    /// The bits set in the keys and values of the records verified.
    ones: u64,
    /// The records verified whose partition was negative.
    failed: u64,
}

impl PolledRecordVerifier {
    /// Verifies one polled record; a missing key or value counts as no bytes.
    fn verify(&mut self, partition: i32, key: Option<&Bytes>, value: Option<&Bytes>) {
        self.records += 1;
        self.ones += key.map_or(0, |k| count_ones(k)) + value.map_or(0, |v| count_ones(v));
        if partition < 0 {
            self.failed += 1;
        }
    }
}

/// Wall-clock milliseconds since the Unix epoch. Both the producer
/// (`CreateTime`) and this consumer run on the same host, so the difference is
/// a meaningful e2e latency (no clock-skew correction needed).
fn now_millis() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

/// Fixed-memory histogram for streaming percentile estimation. 1 ms buckets
/// from 0 to `MAX_LATENCY_MS`; anything larger lands in the last bucket. Mirrors
/// the Java `E2ELatencyBenchmark.LatencyHistogram`.
///
/// The buckets are allocated once, zeroed, so only the pages of the buckets
/// actually written become resident: the reported RSS is the client's, not
/// this 4.8 MB array's. `reset()` zeroes, in place, only the bucket range
/// written since the last reset, so it neither reallocates nor touches the
/// rest of the array.
struct LatencyHistogram {
    buckets: Vec<u64>,
    count: u64,
    sum: u128,
    min: i64,
    max: i64,
    /// Lowest and highest bucket written since `new()` / `reset()`; every
    /// non-zero bucket lies in `lo..=hi`. Meaningless while `count == 0`.
    lo: usize,
    hi: usize,
}

impl LatencyHistogram {
    // 10 minutes: under --peak saturation, e2e latency is backlog age and can far
    // exceed 60s; a 10-min ceiling avoids clamping the tail within a 10-min run.
    // 600k * 8 bytes ≈ 4.8 MB per histogram, of which only the written range
    // is ever resident (see the type's doc).
    const MAX_LATENCY_MS: usize = 600_000;

    fn new() -> Self {
        Self {
            // `vec![0; n]` is a zeroed allocation (calloc): untouched pages stay
            // non-resident.
            buckets: vec![0; Self::MAX_LATENCY_MS + 1],
            count: 0,
            sum: 0,
            min: i64::MAX,
            max: i64::MIN,
            lo: Self::MAX_LATENCY_MS,
            hi: 0,
        }
    }

    /// Empties the histogram in place for the next interval, zeroing only the
    /// buckets written since the last reset.
    fn reset(&mut self) {
        if self.count > 0 {
            self.buckets[self.lo..=self.hi].fill(0);
        }
        self.count = 0;
        self.sum = 0;
        self.min = i64::MAX;
        self.max = i64::MIN;
        self.lo = Self::MAX_LATENCY_MS;
        self.hi = 0;
    }

    fn record(&mut self, latency_ms: i64) {
        let idx = latency_ms.clamp(0, Self::MAX_LATENCY_MS as i64) as usize;
        self.buckets[idx] += 1;
        self.lo = self.lo.min(idx);
        self.hi = self.hi.max(idx);
        self.count += 1;
        self.sum += latency_ms.max(0) as u128;
        self.min = self.min.min(latency_ms);
        self.max = self.max.max(latency_ms);
    }

    /// The written bucket range: the index of its first bucket, and the
    /// buckets. Every bucket outside it is zero.
    fn written(&self) -> (usize, &[u64]) {
        if self.count == 0 {
            (0, &[])
        } else {
            (self.lo, &self.buckets[self.lo..=self.hi])
        }
    }

    fn min(&self) -> i64 {
        if self.count == 0 { 0 } else { self.min }
    }
    fn max(&self) -> i64 {
        if self.count == 0 { 0 } else { self.max }
    }
    fn avg(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum as f64 / self.count as f64
        }
    }

    /// Latency stddev computed from the exact histogram (1 ms quantized).
    fn stddev(&self) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        let mean = self.sum as f64 / self.count as f64;
        let mut var = 0.0;
        let (first, buckets) = self.written();
        for (i, &c) in buckets.iter().enumerate() {
            if c > 0 {
                let d = (first + i) as f64 - mean;
                var += c as f64 * d * d;
            }
        }
        (var / self.count as f64).sqrt()
    }

    fn percentile(&self, pct: f64) -> i64 {
        if self.count == 0 {
            return 0;
        }
        let target = (pct / 100.0 * self.count as f64).ceil() as u64;
        let mut cumulative = 0u64;
        let (first, buckets) = self.written();
        for (i, &c) in buckets.iter().enumerate() {
            cumulative += c;
            if cumulative >= target {
                return (first + i) as i64;
            }
        }
        self.hi as i64
    }
}

/// Records-per-poll distribution over non-empty polls. Each `record(n)` logs the
/// number of records one `poll()` returned. Surfaces mean / min / p50 / p99 / max.
/// Bucketed 0..=MAX_RPP (max.poll.records is bounded, so this is exact for the
/// configured caps in these experiments).
struct RecordsPerPoll {
    buckets: Vec<u64>,
    count: u64,
    sum: u128,
    min: u64,
    max: u64,
}

impl RecordsPerPoll {
    const MAX_RPP: usize = 100_000;

    fn new() -> Self {
        Self { buckets: vec![0; Self::MAX_RPP + 1], count: 0, sum: 0, min: u64::MAX, max: 0 }
    }

    fn record(&mut self, n: u64) {
        let idx = (n as usize).min(Self::MAX_RPP);
        self.buckets[idx] += 1;
        self.count += 1;
        self.sum += n as u128;
        self.min = self.min.min(n);
        self.max = self.max.max(n);
    }

    fn min(&self) -> u64 {
        if self.count == 0 { 0 } else { self.min }
    }
    fn max(&self) -> u64 {
        self.max
    }
    fn mean(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum as f64 / self.count as f64
        }
    }
    fn percentile(&self, pct: f64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let target = (pct / 100.0 * self.count as f64).ceil() as u64;
        let mut cumulative = 0u64;
        for (i, &c) in self.buckets.iter().enumerate() {
            cumulative += c;
            if cumulative >= target {
                return i as u64;
            }
        }
        Self::MAX_RPP as u64
    }
}

/// Samples this process's CPU usage (percent of a single core; may exceed 100%
/// on multi-core work) and resident set size, between successive calls.
///
/// On Linux (the benchmark hosts) this reads `/proc/self/stat` (cumulative
/// utime+stime ticks, diffed over the interval) and `/proc/self/status`
/// (`VmRSS`) directly, like the producer perf test's `ProcSampler` and
/// `JavaE2E.readBusyTicks()`. sysinfo 0.32 computes per-process
/// `cpu_usage()` on Linux only when refreshing *every* process
/// (`ProcessesToUpdate::All`; a `Some(&[pid])` refresh reports 0.0% forever),
/// which would scan all of `/proc` once per interval on a benchmark host.
/// Elsewhere (macOS dev runs) sysinfo is used.
#[cfg(target_os = "linux")]
struct ResourceSampler {
    prev_busy_ticks: u64,
    prev_instant: Instant,
}

/// Linux `USER_HZ` — clock ticks per second used to convert `/proc/self/stat`
/// utime/stime into CPU seconds. Effectively always 100 on Linux.
#[cfg(target_os = "linux")]
const USER_HZ: f64 = 100.0;

#[cfg(target_os = "linux")]
impl ResourceSampler {
    fn new() -> Self {
        Self { prev_busy_ticks: read_busy_ticks(), prev_instant: Instant::now() }
    }

    /// Restart the CPU interval baseline at "now", so the next `sample()`
    /// covers only the time from this call on (used when warmup completes, so
    /// warmup CPU is excluded from the first measured sample).
    fn reset(&mut self) {
        self.prev_busy_ticks = read_busy_ticks();
        self.prev_instant = Instant::now();
    }

    /// Returns `(cpu_percent_of_one_core, rss_mb)` for the interval since the
    /// last call (or since `new()` / `reset()`).
    fn sample(&mut self) -> (f32, f64) {
        let busy = read_busy_ticks();
        let now = Instant::now();
        let dt = now.duration_since(self.prev_instant).as_secs_f64();
        let dticks = busy.saturating_sub(self.prev_busy_ticks);
        self.prev_busy_ticks = busy;
        self.prev_instant = now;
        let cpu = if dt > 0.0 {
            (dticks as f64 / USER_HZ) / dt * 100.0
        } else {
            0.0
        };
        (cpu as f32, read_rss_bytes() as f64 / (1024.0 * 1024.0))
    }
}

/// utime + stime of this process, in clock ticks (0 if unreadable).
#[cfg(target_os = "linux")]
fn read_busy_ticks() -> u64 {
    let Ok(content) = std::fs::read_to_string("/proc/self/stat") else {
        return 0;
    };
    // The comm field (field 2) is wrapped in parens and may contain spaces, so
    // start parsing after the final ')'. utime is field 14, stime field 15,
    // i.e. indices 11 and 12 of the whitespace-split remainder.
    let Some(rparen) = content.rfind(')') else { return 0 };
    let fields: Vec<&str> = content[rparen + 1..].split_whitespace().collect();
    let utime = fields.get(11).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let stime = fields.get(12).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    utime + stime
}

/// Resident set size of this process in bytes, from `VmRSS` (0 if unreadable).
#[cfg(target_os = "linux")]
fn read_rss_bytes() -> u64 {
    let Ok(content) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:")
            && let Some(kb) = rest.split_whitespace().next().and_then(|s| s.parse::<u64>().ok())
        {
            return kb * 1024;
        }
    }
    0
}

#[cfg(not(target_os = "linux"))]
struct ResourceSampler {
    sys: System,
    pid: Pid,
}

#[cfg(not(target_os = "linux"))]
impl ResourceSampler {
    fn new() -> Self {
        let pid = Pid::from_u32(std::process::id());
        let mut sys = System::new();
        // sysinfo only produces a valid `cpu_usage()` after the process has
        // been refreshed twice (the first registers it, the second establishes
        // the CPU baseline). Warm it with two spaced refreshes so the caller's
        // first `sample()` already yields a real reading.
        sys.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
        std::thread::sleep(MINIMUM_CPU_UPDATE_INTERVAL);
        sys.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
        Self { sys, pid }
    }

    /// Restart the CPU interval baseline at "now": sysinfo's `cpu_usage()` is
    /// computed over the span since the previous refresh, so refreshing here
    /// makes the next `sample()` cover only the time from this call on (used
    /// when warmup completes, so warmup CPU is excluded from the first measured
    /// sample).
    fn reset(&mut self) {
        self.sys.refresh_processes(ProcessesToUpdate::Some(&[self.pid]), true);
    }

    /// Returns `(cpu_percent_of_one_core, rss_mb)` for the interval since the
    /// last call (or since `new()` / `reset()`).
    fn sample(&mut self) -> (f32, f64) {
        self.sys.refresh_processes(ProcessesToUpdate::Some(&[self.pid]), true);
        match self.sys.process(self.pid) {
            Some(p) => (p.cpu_usage(), p.memory() as f64 / (1024.0 * 1024.0)),
            None => (0.0, 0.0),
        }
    }
}

/// Diagnostic: verify the CPU/RSS sampler against a known CPU-burning workload.
fn selftest_cpu() {
    println!("ResourceSampler self-test (burning CPU on this thread)...");
    let mut sampler = ResourceSampler::new();
    let mut x: u64 = 0;
    for i in 0..5 {
        let spin_until = Instant::now() + Duration::from_millis(800);
        while Instant::now() < spin_until {
            for _ in 0..200_000 {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
            }
        }
        let (cpu, rss) = sampler.sample();
        println!("  sample {i}: cpu={cpu:.1}% rss={rss:.1}MB  (sink={})", x & 0xff);
    }
}

struct Args {
    bootstrap: String,
    topic: String,
    group_id: String,
    throughput: u64,
    duration_s: u64,
    message_size: u64,
    partitions: u32,
    warmup_messages: u64,
    interval_s: u64,
    poll_timeout_ms: u64,
    join_timeout_s: u64,
    offset_reset: String,
    results_dir: String,
    produce: bool,
    create_topic: bool,
    verbose: bool,
    /// Run the producer at unbounded peak rate.
    peak: bool,
    /// Topic `retention.ms` used at create time (bounds disk under peak load).
    retention_ms: i64,
    /// Override the producer's record count (else derived from throughput×duration).
    num_records: Option<u64>,
    /// Fetch-config overrides injected into the consumer via
    /// `ConsumerConfig::new`. `None` => use the client default.
    fetch_min_bytes: Option<i64>,
    fetch_max_wait_ms: Option<i64>,
    max_partition_fetch_bytes: Option<i64>,
    fetch_max_bytes: Option<i64>,
    max_poll_records: Option<i64>,
    /// Kafka client properties file (e.g. SASL_SSL creds for Confluent Cloud).
    /// Merged into the consumer, admin client and load producer props.
    client_config: Option<String>,
    /// `compression.type` of the load producer. `None` => its default.
    compression_type: Option<String>,
    /// Where to also write the run's summary in the shape the producer
    /// harnesses' `results.json` has (read by `cargo xtask perf-cloud`).
    results_file: Option<String>,
    /// Fail the run when the measured p99 latency exceeds it (ms); 0 = off.
    p99_limit_ms: u64,
    /// The hidden `--load-only`: run only the load producer (the child
    /// process the measuring parent starts).
    load_only: bool,
    /// `DO_VERIFY` from the environment: on (the default) only for exactly
    /// `True`, as the producer perf test reads it. Reads every polled key and
    /// value and checks the partitions.
    do_verify: bool,
}

impl Args {
    fn parse() -> Result<Self, String> {
        let ts = now_millis();
        let mut a = Args {
            bootstrap: "localhost:9092".to_string(),
            topic: "consumer-perf-bench".to_string(),
            group_id: format!("consumer-perf-{ts}"),
            throughput: 50_000,
            duration_s: 60,
            message_size: 1024,
            partitions: 8,
            warmup_messages: 5_000,
            interval_s: 5,
            poll_timeout_ms: 500,
            join_timeout_s: 120,
            offset_reset: "latest".to_string(),
            results_dir: "consumer-perf/results".to_string(),
            produce: true,
            create_topic: true,
            verbose: false,
            peak: false,
            retention_ms: 3_600_000,
            num_records: None,
            fetch_min_bytes: None,
            fetch_max_wait_ms: None,
            max_partition_fetch_bytes: None,
            fetch_max_bytes: None,
            max_poll_records: None,
            client_config: None,
            compression_type: None,
            results_file: None,
            p99_limit_ms: 0,
            load_only: false,
            do_verify: std::env::var("DO_VERIFY").unwrap_or_else(|_| "True".to_string()) == "True",
        };
        let mut it = std::env::args().skip(1);
        while let Some(arg) = it.next() {
            let mut next = || it.next().ok_or_else(|| format!("missing value for {arg}"));
            match arg.as_str() {
                "--bootstrap" | "-b" => a.bootstrap = next()?,
                "--topic" | "-t" => a.topic = next()?,
                "--group-id" | "-g" => a.group_id = next()?,
                "--throughput" | "-r" => a.throughput = parse_value(&arg, next()?)?,
                "--duration" | "-d" => a.duration_s = parse_value(&arg, next()?)?,
                "--message-size" => a.message_size = parse_value(&arg, next()?)?,
                "--partitions" => a.partitions = parse_value(&arg, next()?)?,
                "--warmup-messages" | "-w" => a.warmup_messages = parse_value(&arg, next()?)?,
                "--interval" => a.interval_s = parse_value(&arg, next()?)?,
                "--poll-timeout-ms" => a.poll_timeout_ms = parse_value(&arg, next()?)?,
                "--join-timeout" => a.join_timeout_s = parse_value(&arg, next()?)?,
                "--offset-reset" => a.offset_reset = next()?,
                "--results-dir" => a.results_dir = next()?,
                "--no-produce" => a.produce = false,
                "--no-create-topic" => a.create_topic = false,
                "--verbose" | "-v" => a.verbose = true,
                "--peak" => a.peak = true,
                "--retention-ms" => a.retention_ms = parse_value(&arg, next()?)?,
                "--num-records" => a.num_records = Some(parse_value(&arg, next()?)?),
                "--fetch-min-bytes" => a.fetch_min_bytes = Some(parse_value(&arg, next()?)?),
                "--fetch-max-wait-ms" => a.fetch_max_wait_ms = Some(parse_value(&arg, next()?)?),
                "--max-partition-fetch-bytes" => a.max_partition_fetch_bytes = Some(parse_value(&arg, next()?)?),
                "--fetch-max-bytes" => a.fetch_max_bytes = Some(parse_value(&arg, next()?)?),
                "--max-poll-records" => a.max_poll_records = Some(parse_value(&arg, next()?)?),
                "--client-config" => a.client_config = Some(next()?),
                "--compression-type" => {
                    let codec = next()?;
                    // Rejected here rather than by the load producer's config.
                    if !matches!(codec.as_str(), "none" | "gzip" | "snappy" | "lz4" | "zstd") {
                        return Err(format!(
                            "invalid --compression-type '{codec}' (expected one of: none, gzip, snappy, lz4, zstd)"
                        ));
                    }
                    a.compression_type = Some(codec);
                },
                "--results-file" => a.results_file = Some(next()?),
                "--p99-limit-ms" => a.p99_limit_ms = parse_value(&arg, next()?)?,
                "--load-only" => a.load_only = true,
                "--help" | "-h" => return Err("help".to_string()),
                other => return Err(format!("unknown argument: {other}")),
            }
        }
        Ok(a)
    }
}

/// Parses a numeric flag's value; the error names the flag and the value.
fn parse_value<T: std::str::FromStr>(flag: &str, value: String) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|e| format!("invalid value '{value}' for {flag}: {e}"))
}

fn print_usage() {
    eprintln!(
        "Consumer e2e-latency benchmark (Rust Kafka consumer)\n\n\
         USAGE: cargo run -p consumer-perf --release -- [OPTIONS]\n\n\
         OPTIONS:\n  \
           -b, --bootstrap <HOST:PORT>   Bootstrap servers (default: localhost:9092)\n  \
           -t, --topic <NAME>            Topic (default: consumer-perf-bench)\n  \
           -g, --group-id <ID>           Consumer group id (default: consumer-perf-<ts>)\n  \
           -r, --throughput <MSG/S>      Producer target throughput (default: 50000)\n  \
           -d, --duration <SECONDS>      Measurement window after warmup (default: 60)\n  \
               --message-size <BYTES>    Record size for the producer (default: 1024)\n  \
               --partitions <N>          Partitions when creating the topic (default: 8)\n  \
           -w, --warmup-messages <N>     Records to skip before measuring, 0 for none (default: 5000)\n  \
               --interval <SECONDS>      Metric reporting interval (default: 5)\n  \
               --poll-timeout-ms <MS>    poll() timeout (default: 500)\n  \
               --join-timeout <SECONDS>  Max wait for partition assignment (default: 120)\n  \
               --offset-reset <latest|earliest>  auto.offset.reset (default: latest)\n  \
               --results-dir <DIR>       Output dir (default: consumer-perf/results)\n  \
               --no-produce              Don't launch a producer (drive it externally)\n  \
               --no-create-topic         Don't create/verify the topic\n  \
               --peak                    Run the producer unbounded; saturates the consumer\n  \
               --retention-ms <MS>       Topic retention.ms at create time (default: 3600000; lower bounds disk under peak)\n  \
               --num-records <N>         Override the producer's record count (default: throughput×(duration+30)+warmup)\n  \
               --fetch-min-bytes <N>     fetch.min.bytes (client default 1)\n  \
               --fetch-max-wait-ms <N>   fetch.max.wait.ms (client default 500)\n  \
               --max-partition-fetch-bytes <N>  max.partition.fetch.bytes (client default 1MB)\n  \
               --fetch-max-bytes <N>     fetch.max.bytes (client default 50MB)\n  \
               --max-poll-records <N>    max.poll.records (client default 500)\n  \
               --compression-type <CODEC>  Producer compression.type: none|gzip|snappy|lz4|zstd (default: producer default)\n  \
               --client-config <FILE>    Client properties file (e.g. SASL), also given to the producer\n  \
               --results-file <FILE>     Also write the summary as results.json (perf-cloud's shape)\n  \
               --p99-limit-ms <MS>       Fail when the p99 latency exceeds it, 0 for no limit (default: 0)\n  \
           -v, --verbose                 Log every poll (record counts / heartbeats)\n\n\
         ENVIRONMENT:\n  \
           DO_VERIFY=<True|...>          Read every polled key and value, check partitions; on only for True (default: True)\n"
    );
}

/// Reads `--client-config`: `key=value` lines, `#` comments and blank lines
/// skipped, both sides trimmed.
fn load_client_config(path: &str) -> Result<Vec<(String, String)>, String> {
    let content = std::fs::read_to_string(path).map_err(|e| format!("failed to read --client-config {path}: {e}"))?;
    Ok(content
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect())
}

/// Creates (or verifies) the topic with the admin client. Best-effort: a
/// failure here is non-fatal (the topic may already exist, or auto-create may
/// be on); we log and continue.
async fn ensure_topic(args: &Args, client_config: &[(String, String)]) {
    println!(">>> Ensuring topic '{}' ({} partitions)...", args.topic, args.partitions);
    // The client config authenticates topic creation as the consumer and the
    // load producer.
    let mut props = HashMap::from([("bootstrap.servers".to_string(), args.bootstrap.clone())]);
    props.extend(client_config.iter().cloned());
    let admin = match AdminClientConfig::new(&props).and_then(AdminClient::create) {
        Ok(admin) => admin,
        Err(e) => {
            println!("    WARN: could not create the admin client: {e} (continuing)");
            return;
        },
    };
    // Roll segments at 512 MB so retention can actually purge old data during a
    // long high-throughput run (bounds disk under --peak). The replication
    // factor is left to the broker default (a hardcoded RF=1 is rejected by
    // Confluent Cloud), matching the librdkafka/Java arms and the Python
    // harness's recreate_topic.
    let configs = BTreeMap::from([
        ("retention.ms".to_string(), args.retention_ms.to_string()),
        ("segment.bytes".to_string(), "536870912".to_string()),
    ]);
    let partitions = i32::try_from(args.partitions).unwrap_or(i32::MAX);
    let topic = NewTopic::with_num_partitions_replication_factor(args.topic.clone(), Some(partitions), None)
        .set_configs(Some(configs));
    let result = admin.create_topics_with_options(&[topic], CreateTopicsOptions::new());
    match result.all().get().await {
        Ok(()) => println!("    topic ready"),
        Err(e) if e.is_topic_exists_error() => println!("    (topic already exists)"),
        Err(e) => println!("    WARN: could not create the topic: {e} (continuing)"),
    }
    admin.close().await;
}

/// The load child, as the measuring parent sees it: this binary run again with
/// `--load-only`, producing with the Rust client's `KafkaProducer` at a fixed
/// throughput (`--peak`: unbounded), `acks=1`, `--message-size` values and
/// `--compression-type`. It produces enough records to cover warmup + the full
/// measurement window plus slack, so the stream never dries up
/// mid-measurement. Dropping it stops the child, on an error return too.
struct Load {
    child: Option<Child>,
}

impl Load {
    fn start(args: &Args) -> Result<Self, String> {
        // Records must outlast warmup + the measurement window. For a fixed rate,
        // derive from throughput×duration + slack (override with --num-records).
        let total_records = args
            .num_records
            .unwrap_or_else(|| args.throughput * (args.duration_s + 30) + args.warmup_messages);
        // `-1` = unbounded peak (kafka-producer-perf-test's convention).
        let throughput_arg = if args.peak {
            "-1".to_string()
        } else {
            args.throughput.to_string()
        };
        println!(
            ">>> Launching producer: throughput={} ({}), {} bytes, ~{} records, compression={}",
            throughput_arg,
            if args.peak { "PEAK/unbounded" } else { "fixed msg/s" },
            args.message_size,
            total_records,
            args.compression_type.as_deref().unwrap_or("default")
        );
        let exe = std::env::current_exe().map_err(|e| format!("cannot find this binary: {e}"))?;
        let mut command = Command::new(exe);
        command
            .arg("--load-only")
            .args(["--bootstrap", &args.bootstrap, "--topic", &args.topic])
            .args(["--throughput", &args.throughput.to_string()])
            .args(["--message-size", &args.message_size.to_string()])
            .args(["--num-records", &total_records.to_string()]);
        if args.peak {
            command.arg("--peak");
        }
        if let Some(codec) = &args.compression_type {
            command.args(["--compression-type", codec]);
        }
        if let Some(path) = &args.client_config {
            command.args(["--client-config", path]);
        }
        // The child's stdin is a pipe whose write end only this process
        // holds, so its end of file tells the child this process ended.
        let child = command
            .stdin(Stdio::piped())
            .spawn()
            .map_err(|e| format!("cannot start the load process: {e}"))?;
        Ok(Self { child: Some(child) })
    }

    /// Whether the child has exited on its own, which it does only on a
    /// failure: how it exited.
    fn exited(&mut self) -> Option<String> {
        let child = self.child.as_mut()?;
        match child.try_wait() {
            Ok(Some(status)) => {
                self.child = None;
                Some(format!("the load process exited: {status}"))
            },
            _ => None,
        }
    }

    /// Stops the child, dropping what it still has queued, as killing the load
    /// generator did: SIGTERM, then SIGKILL if it has not exited within 5 s.
    fn stop(&mut self) {
        let Some(mut child) = self.child.take() else { return };
        #[cfg(unix)]
        if let Ok(pid) = libc::pid_t::try_from(child.id()) {
            // SAFETY: kill(2) on our own unreaped child; no memory is involved.
            unsafe {
                libc::kill(pid, libc::SIGTERM);
            }
        }
        drop(child.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            match child.try_wait() {
                Ok(None) => std::thread::sleep(Duration::from_millis(10)),
                _ => return,
            }
        }
        let _ = child.kill();
        let _ = child.wait();
    }
}

impl Drop for Load {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The `--load-only` child: produces `--num-records` records to `--topic` at
/// `--throughput` records/s (`--peak`: unbounded), then keeps the producer,
/// delivering what it queued, until the parent stops it. SIGTERM keeps its
/// default action, so the parent's stop ends the child at once.
async fn load_only(args: Args) -> Result<(), String> {
    // The end of stdin, a pipe from the parent: the parent closed it or died.
    std::thread::spawn(|| {
        let mut byte = [0u8; 1];
        loop {
            match std::io::stdin().read(&mut byte) {
                Ok(0) => std::process::exit(0),
                Err(e) if e.kind() != std::io::ErrorKind::Interrupted => std::process::exit(0),
                _ => {},
            }
        }
    });
    #[cfg(target_os = "linux")]
    // SAFETY: prctl(2) with integer arguments only.
    unsafe {
        libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
    }
    let client_config = match &args.client_config {
        Some(path) => load_client_config(path)?,
        None => Vec::new(),
    };
    // Bootstrap, then the client config (SASL_SSL etc.), then acks=1 and the
    // compression.
    let mut props = HashMap::from([
        ("bootstrap.servers".to_string(), args.bootstrap.clone()),
        ("client.id".to_string(), "consumer-perf-load".to_string()),
    ]);
    props.extend(client_config);
    props.insert("acks".to_string(), "1".to_string());
    if let Some(codec) = &args.compression_type {
        props.insert("compression.type".to_string(), codec.clone());
    }
    let producer = ProducerConfig::new(&props)
        .and_then(|config| {
            KafkaProducer::<Vec<u8>, Vec<u8>>::new(config, ByteArraySerializer::new(), ByteArraySerializer::new())
        })
        .map_err(|e| format!("failed to create the producer: {e}"))?;
    let value: Vec<u8> = (0..args.message_size)
        .map(|i| (i.wrapping_mul(2654435761) >> 13) as u8)
        .collect();
    let total_records = args.num_records.unwrap_or(0);
    let start = Instant::now();
    // The rate is checked every `step` records: often enough for a smooth
    // rate, rarely enough to cost nothing at a high one.
    let step = (args.throughput / 1000).max(1);
    let mut errors = 0u64;
    for sent in 1..=total_records {
        let record: ProducerRecord<&[u8], &[u8]> = ProducerRecord::new(args.topic.clone(), Some(value.as_slice()));
        // The delivery is not waited for: the record's future is dropped.
        if let Err(e) = producer.send(record, None).await {
            if errors == 0 {
                eprintln!("load: send failed: {e}");
            }
            errors += 1;
        }
        if !args.peak && args.throughput > 0 && sent % step == 0 {
            let due = start + Duration::from_secs_f64(sent as f64 / args.throughput as f64);
            tokio::time::sleep_until(due.into()).await;
        }
    }
    if errors > 1 {
        eprintln!("load: {errors} sends failed");
    }
    // The records sent are delivered while the parent measures; the parent
    // ends this process.
    std::future::pending::<()>().await;
    drop(producer);
    Ok(())
}

#[tokio::main]
async fn main() {
    // Install a backend for the `log` facade so the client's join / heartbeat /
    // coordinator / fetch logs surface. Controlled by RUST_LOG, e.g.:
    //   RUST_LOG=confluent_kafka=debug          (all client logs)
    //   RUST_LOG=confluent_kafka::consumer::internals::coordinator_request_manager=debug,\
    //            confluent_kafka::consumer::internals::consumer_membership_manager=trace
    // Default (RUST_LOG unset) shows warn+ so a stuck join still surfaces warnings.
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn"))
        .format_timestamp_millis()
        .init();

    if std::env::args().any(|a| a == "--selftest-cpu") {
        selftest_cpu();
        return;
    }
    let args = match Args::parse() {
        Ok(a) => a,
        Err(msg) => {
            if msg != "help" {
                eprintln!("error: {msg}\n");
            }
            print_usage();
            std::process::exit(if msg == "help" { 0 } else { 2 });
        },
    };

    if args.load_only {
        if let Err(e) = load_only(args).await {
            eprintln!("load: {e}");
            std::process::exit(1);
        }
        return;
    }
    if let Err(e) = run(args).await {
        eprintln!("benchmark failed: {e}");
        std::process::exit(1);
    }
}

async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    println!("{}", "=".repeat(70));
    println!("Consumer E2E Latency Benchmark — Rust Kafka Consumer");
    println!("{}", "=".repeat(70));
    println!("Bootstrap:   {}", args.bootstrap);
    println!("Topic:       {}", args.topic);
    println!("Group:       {}", args.group_id);
    println!("Throughput:  {} msg/s", args.throughput);
    println!("Duration:    {} s (after warmup)", args.duration_s);
    println!("Msg size:    {} bytes", args.message_size);
    println!("Warmup:      {} messages", args.warmup_messages);
    println!("Interval:    {} s", args.interval_s);
    println!("Verify:      {}", if args.do_verify { "on (DO_VERIFY=True)" } else { "off" });
    println!("{}", "=".repeat(70));

    let client_config = match &args.client_config {
        Some(path) => load_client_config(path)?,
        None => Vec::new(),
    };
    if args.create_topic {
        ensure_topic(&args, &client_config).await;
    }

    // KIP-848 ("consumer") protocol only. `latest` (default) so we measure live
    // records; `earliest` available via --offset-reset for comparison.
    // Auto-commit on: this is a throughput/latency probe, commit cost is part
    // of a realistic consumer; offsets don't matter (fresh group each run).
    println!("Offset reset: {}", args.offset_reset);
    // The config is built from one properties map: bootstrap, the fetch flags
    // given (a fetch setting left unset keeps the client default), the
    // --client-config file, then the fixed keys below.
    let mut props: HashMap<String, String> = HashMap::new();
    props.insert("bootstrap.servers".to_string(), args.bootstrap.clone());
    if let Some(v) = args.fetch_min_bytes {
        props.insert("fetch.min.bytes".to_string(), v.to_string());
    }
    if let Some(v) = args.fetch_max_wait_ms {
        props.insert("fetch.max.wait.ms".to_string(), v.to_string());
    }
    if let Some(v) = args.max_partition_fetch_bytes {
        props.insert("max.partition.fetch.bytes".to_string(), v.to_string());
    }
    if let Some(v) = args.fetch_max_bytes {
        props.insert("fetch.max.bytes".to_string(), v.to_string());
    }
    if let Some(v) = args.max_poll_records {
        props.insert("max.poll.records".to_string(), v.to_string());
    }
    if let Some(ref path) = args.client_config {
        props.extend(client_config.iter().cloned());
        println!("Client config: loaded {path} (SASL/SSL etc.)");
    }
    println!(
        "Fetch config: fetch.min.bytes={} fetch.max.wait.ms={} max.partition.fetch.bytes={} \
         fetch.max.bytes={} max.poll.records={}",
        args.fetch_min_bytes.map_or("default".to_string(), |v| v.to_string()),
        args.fetch_max_wait_ms.map_or("default".to_string(), |v| v.to_string()),
        args.max_partition_fetch_bytes.map_or("default".to_string(), |v| v.to_string()),
        args.fetch_max_bytes.map_or("default".to_string(), |v| v.to_string()),
        args.max_poll_records.map_or("default".to_string(), |v| v.to_string()),
    );
    // The map is the config's only input, as in Java: `ConsumerConfig::new`
    // validates every key, `auto.offset.reset` included.
    props.insert("client.id".to_string(), "consumer-perf".to_string());
    props.insert("group.id".to_string(), args.group_id.clone());
    props.insert("group.protocol".to_string(), "consumer".to_string());
    props.insert("auto.offset.reset".to_string(), args.offset_reset.clone());
    props.insert("enable.auto.commit".to_string(), "true".to_string());
    let config = ConsumerConfig::new(&props)?;

    // The histograms are allocated once, here, before the client has allocated
    // and freed anything large: glibc raises its mmap threshold when a large
    // mmap'd block is freed, after which a large calloc may be carved from a
    // freed heap region and memset, making the whole array resident. Allocated
    // now they are fresh zero pages, resident only where written.
    let mut overall = LatencyHistogram::new();
    let mut interval_hist = LatencyHistogram::new();
    // Records-per-poll distribution over NON-EMPTY polls during the measurement
    // window only (mirrors the C harness's batch_calls/batch_records, which count
    // only batches that returned records, post-warmup). Each entry is the record
    // count of one poll() that returned >=1 record.
    let mut rpp = RecordsPerPoll::new();

    let mut consumer = KafkaConsumer::<Bytes, Bytes>::new(config, BytesDeserializer::new(), BytesDeserializer::new())?;
    // DO_VERIFY=True: the per-record loop reads each polled key and value and
    // checks its partition.
    let mut verifier = args.do_verify.then(PolledRecordVerifier::default);

    consumer.subscribe_with_topics(vec![args.topic.clone()]).await?;
    println!("\n>>> Subscribed; waiting for partition assignment (KIP-848 join)...");

    // Wait for assignment before starting the producer, so the very first
    // produced records are not unfairly counted against join latency.
    let poll_timeout = Duration::from_millis(args.poll_timeout_ms);
    let join_start = Instant::now();
    let join_timeout = Duration::from_secs(args.join_timeout_s);
    let mut last_join_log = Instant::now();
    loop {
        // Poll drives the background join handshake and the app-side event loop.
        let recs = consumer.poll(poll_timeout).await?;
        let assigned = consumer.assignment().len();
        if assigned > 0 {
            println!(
                "    assigned {assigned} partition(s) after {:.1}s",
                join_start.elapsed().as_secs_f64()
            );
            break;
        }
        // Heartbeat so a slow join is visible rather than looking hung.
        if last_join_log.elapsed() >= Duration::from_secs(5) {
            println!(
                "    [join] {:.0}s elapsed, assignment=0, last poll returned {} records",
                join_start.elapsed().as_secs_f64(),
                recs.count()
            );
            last_join_log = Instant::now();
        }
        if join_start.elapsed() >= join_timeout {
            return Err(format!(
                "timed out ({}s) waiting for partition assignment — the KIP-848 join did not \
                 complete (see the known consumer initial-join-latency bug); raise --join-timeout \
                 or investigate the client join path",
                args.join_timeout_s
            )
            .into());
        }
    }

    // Settle to the live edge BEFORE starting the producer: poll (discarding any
    // records) until an empty poll, so the consumer is positioned at `latest` and
    // fully caught up. This guarantees every measured record was produced *after*
    // the consumer was already polling — no pre-existing/past data is counted.
    if args.produce {
        println!(">>> Settling to the live edge (polling until empty) before starting producer...");
        let settle_deadline = Instant::now() + Duration::from_secs(15);
        let mut empties = 0u32;
        loop {
            let recs = consumer.poll(poll_timeout).await?;
            if recs.is_empty() {
                empties += 1;
                if empties >= 2 {
                    break; // two consecutive empty polls ⇒ positioned at latest, caught up
                }
            } else {
                empties = 0; // drained pre-existing tail; keep going until empty
            }
            if Instant::now() >= settle_deadline {
                println!("    (settle timeout — proceeding; positions should be at latest)");
                break;
            }
        }
        println!("    at live edge; starting producer now.");
    }

    // Start the live producer now that the consumer is polling at the live edge.
    let mut load: Option<Load> = if args.produce {
        match Load::start(&args) {
            Ok(load) => Some(load),
            Err(e) => return Err(format!("failed to launch producer ({e})").into()),
        }
    } else {
        println!(">>> --no-produce: drive the producer externally now.");
        None
    };

    let mut sampler = ResourceSampler::new();
    // Run-level current-RSS aggregation (avg/min/max over interval samples).
    let mut rss_sum = 0.0f64;
    let mut rss_min = f64::MAX;
    let mut rss_max = 0.0f64;
    let mut rss_samples: u64 = 0;
    let mut cpu_sum = 0.0f64;
    let mut cpu_min = f64::MAX;
    let mut cpu_max = 0.0f64;

    let mut messages_consumed: u64 = 0;
    // With no warmup the measurement starts with the first poll.
    let mut warmup_complete = args.warmup_messages == 0;
    let mut measure_start = Instant::now();
    let mut interval_start = Instant::now();
    let mut interval_count: u64 = 0;

    // Prepare output sink.
    let run_dir = PathBuf::from(&args.results_dir).join(args.group_id.clone());
    fs::create_dir_all(&run_dir)?;
    let mut jsonl = File::create(run_dir.join("metrics.jsonl"))?;
    write_config(&run_dir, &args)?;

    println!(
        "\n>>> Measuring (warmup {} msgs, then {} s)...\n",
        args.warmup_messages, args.duration_s
    );

    // Safety bound so a dead producer can't hang the run forever.
    let loop_start = Instant::now();
    let no_data_deadline = loop_start + Duration::from_secs(120);
    let mut first_record_seen = false;
    let mut polls: u64 = 0;
    // Localize the bottleneck: wall time spent inside `poll().await` vs. inside
    // the harness's own per-record processing. If poll dominates, the ceiling is
    // in the client, not this loop.
    let mut poll_nanos: u128 = 0;
    let mut proc_nanos: u128 = 0;

    'outer: loop {
        let p0 = Instant::now();
        let records = consumer.poll(poll_timeout).await?;
        poll_nanos += p0.elapsed().as_nanos();
        polls += 1;

        if records.is_empty() {
            if let Some(message) = load.as_mut().and_then(Load::exited) {
                return Err(message.into());
            }
            if Instant::now() >= no_data_deadline && messages_consumed == 0 {
                return Err("no records received within 120s (producer not running?)".into());
            }
            if warmup_complete && measure_start.elapsed() >= Duration::from_secs(args.duration_s) {
                break 'outer;
            }
            continue;
        }
        if !first_record_seen {
            first_record_seen = true;
            println!(
                ">>> first records arrived {:.1}s after producer start (after {polls} polls)",
                loop_start.elapsed().as_secs_f64()
            );
        }

        // Tight per-record loop: verify (DO_VERIFY), count, skip warmup, record
        // e2e latency. No assignment lookups; the BytesDeserializer already ran
        // in the client, and bytes are derived from the fixed record size at
        // summary.
        // Track the records-per-poll distribution over the measurement window
        // (post-warmup, non-empty polls only).
        if warmup_complete {
            rpp.record(records.count() as u64);
        }

        let q0 = Instant::now();
        let poll_now = now_millis();
        for record in &records {
            // Every polled record, the warmup's included.
            if let Some(v) = verifier.as_mut() {
                v.verify(record.partition(), record.key(), record.value());
            }
            messages_consumed += 1;
            if messages_consumed <= args.warmup_messages {
                if messages_consumed == args.warmup_messages {
                    warmup_complete = true;
                    measure_start = Instant::now();
                    interval_start = measure_start;
                    // The sampler's baseline dates from before warmup; restart it
                    // so the first measured CPU sample (and therefore the
                    // summary's CPU average) excludes warmup CPU time.
                    sampler.reset();
                    println!("    warmup complete ({} msgs); measuring now", args.warmup_messages);
                }
                continue;
            }
            let ts = record.timestamp();
            if ts > 0 {
                let latency = poll_now - ts;
                overall.record(latency);
                interval_hist.record(latency);
            }
        }
        proc_nanos += q0.elapsed().as_nanos();

        // Interval reporting (only after warmup).
        if warmup_complete && interval_start.elapsed() >= Duration::from_secs(args.interval_s) {
            let elapsed_s = interval_start.elapsed().as_secs_f64();
            let (cpu, rss_mb) = sampler.sample();
            rss_sum += rss_mb;
            if rss_mb < rss_min {
                rss_min = rss_mb;
            }
            if rss_mb > rss_max {
                rss_max = rss_mb;
            }
            rss_samples += 1;
            let cpu_f64 = cpu as f64;
            cpu_sum += cpu_f64;
            if cpu_f64 < cpu_min {
                cpu_min = cpu_f64;
            }
            if cpu_f64 > cpu_max {
                cpu_max = cpu_f64;
            }
            let icount = interval_hist.count;
            let throughput = icount as f64 / elapsed_s;
            emit_interval(
                &mut jsonl,
                interval_count,
                measure_start.elapsed().as_secs_f64(),
                elapsed_s,
                icount,
                throughput,
                &interval_hist,
                cpu,
                rss_mb,
            )?;
            interval_hist.reset();
            interval_start = Instant::now();
            interval_count += 1;
        }

        if warmup_complete && measure_start.elapsed() >= Duration::from_secs(args.duration_s) {
            break 'outer;
        }
    }

    let measured_duration_s = measure_start.elapsed().as_secs_f64();

    // Stop the producer (it may still be producing its slack records).
    if let Some(mut load) = load.take() {
        load.stop();
    }

    // Bytes derived from the fixed producer record size (the load produces
    // exactly --message-size payloads), whether or not DO_VERIFY reads the
    // key and value.
    let total_bytes = overall.count as u128 * args.message_size as u128;

    // Bottleneck localization: share of wall time in poll() vs. our processing.
    let busy = (poll_nanos + proc_nanos).max(1) as f64;
    println!(
        "\nLoop breakdown over {polls} polls: poll().await={:.1}%  per-record processing={:.1}%  \
         (avg {:.0} records/poll)",
        100.0 * poll_nanos as f64 / busy,
        100.0 * proc_nanos as f64 / busy,
        overall.count as f64 / polls.max(1) as f64,
    );
    println!(
        "Records/poll distribution (non-empty polls, post-warmup): \
         n={} min={} mean={:.1} p50={} p99={} max={}",
        rpp.count,
        rpp.min(),
        rpp.mean(),
        rpp.percentile(50.0),
        rpp.percentile(99.0),
        rpp.max(),
    );

    let rss_avg = if rss_samples > 0 {
        rss_sum / rss_samples as f64
    } else {
        0.0
    };
    let rss_min_out = if rss_samples > 0 { rss_min } else { 0.0 };
    let cpu_avg = if rss_samples > 0 {
        cpu_sum / rss_samples as f64
    } else {
        0.0
    };
    let cpu_min_out = if rss_samples > 0 { cpu_min } else { 0.0 };
    write_summary(
        &mut jsonl,
        &run_dir,
        &args.topic,
        args.results_file.as_deref().map(Path::new),
        &overall,
        total_bytes,
        measured_duration_s,
        args.warmup_messages,
        &rpp,
        verifier.as_ref(),
        cpu_avg,
        cpu_min_out,
        cpu_max,
        rss_avg,
        rss_min_out,
        rss_max,
    )?;

    println!("\nResults written to: {}", run_dir.display());

    // Closed only once the results are on disk: a close error (e.g. a KIP-848
    // leave-group timeout) says nothing about the measurement, so it is a
    // warning and neither discards the results nor changes the exit status.
    if let Err(e) = consumer.close().await {
        eprintln!("warning: closing the consumer failed: {e}");
    }
    if let Some(v) = verifier.as_ref().filter(|v| v.failed > 0) {
        eprintln!("FAIL: {} polled records had a negative partition", v.failed);
        std::process::exit(1);
    }
    if overall.count == 0 {
        return Err("no records measured".into());
    }
    let p99 = overall.percentile(99.0);
    if args.p99_limit_ms > 0 && p99 > args.p99_limit_ms as i64 {
        return Err(format!("p99 latency {p99} ms exceeds {} ms budget", args.p99_limit_ms).into());
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn emit_interval(
    jsonl: &mut File,
    idx: u64,
    elapsed_total_s: f64,
    interval_s: f64,
    msgs: u64,
    throughput: f64,
    hist: &LatencyHistogram,
    cpu: f32,
    rss_mb: f64,
) -> std::io::Result<()> {
    let avg = hist.avg();
    let p50 = hist.percentile(50.0);
    let p99 = hist.percentile(99.0);
    let p999 = hist.percentile(99.9);
    let max = hist.max();
    println!(
        "[interval {idx}] t={elapsed_total_s:6.1}s msgs={msgs:>7} thr={throughput:>9.0} msg/s  \
         avg={avg:6.2} p50={p50} p99={p99} p999={p999} max={max} ms  cpu={cpu:5.1}% rss={rss_mb:6.1}MB"
    );
    writeln!(
        jsonl,
        "{{\"type\":\"interval\",\"idx\":{idx},\"elapsed_s\":{elapsed_total_s:.2},\
         \"interval_s\":{interval_s:.2},\"msgs\":{msgs},\"throughput_msg_s\":{throughput:.2},\
         \"lat_avg_ms\":{avg:.2},\"lat_p50_ms\":{p50},\"lat_p99_ms\":{p99},\"lat_p999_ms\":{p999},\
         \"lat_max_ms\":{max},\"cpu_pct\":{cpu:.1},\"rss_mb\":{rss_mb:.1}}}"
    )?;
    jsonl.flush()
}

#[expect(clippy::too_many_arguments)]
fn write_summary(
    jsonl: &mut File,
    run_dir: &Path,
    topic: &str,
    results_file: Option<&Path>,
    hist: &LatencyHistogram,
    total_bytes: u128,
    duration_s: f64,
    warmup: u64,
    rpp: &RecordsPerPoll,
    verifier: Option<&PolledRecordVerifier>,
    cpu_avg: f64,
    cpu_min: f64,
    cpu_max: f64,
    rss_avg: f64,
    rss_min: f64,
    rss_max: f64,
) -> std::io::Result<()> {
    let measured = hist.count;
    let throughput_msg_s = if duration_s > 0.0 {
        measured as f64 / duration_s
    } else {
        0.0
    };
    let throughput_mb_s = if duration_s > 0.0 {
        (total_bytes as f64 / (1024.0 * 1024.0)) / duration_s
    } else {
        0.0
    };
    let (min, avg, max) = (hist.min(), hist.avg(), hist.max());
    let stddev = hist.stddev();
    let p50 = hist.percentile(50.0);
    let p90 = hist.percentile(90.0);
    let p95 = hist.percentile(95.0);
    let p99 = hist.percentile(99.0);
    let p999 = hist.percentile(99.9);

    println!("\n{}", "=".repeat(70));
    println!("SUMMARY — Rust Kafka Consumer (warmup {warmup} excluded)");
    println!("{}", "=".repeat(70));
    println!("Measured messages: {measured}");
    println!("Duration:          {duration_s:.2} s");
    println!("Throughput:        {throughput_msg_s:.0} msg/s  ({throughput_mb_s:.2} MiB/s)");
    println!(
        "E2E latency (ms):  min={min} avg={avg:.2} stddev={stddev:.2} p50={p50} p90={p90} p95={p95} p99={p99} p99.9={p999} max={max}"
    );
    println!("CPU (% one core):  avg={cpu_avg:.1} min={cpu_min:.1} max={cpu_max:.1}");
    println!("RSS (MB, current): avg={rss_avg:.1} min={rss_min:.1} max={rss_max:.1}");
    // Every record polled, the warmup's included.
    if let Some(v) = verifier {
        println!(
            "Verified records:  {} polled  (bits set: {}, failed: {})",
            v.records, v.ones, v.failed
        );
    }
    println!("{}", "=".repeat(70));

    let rpp_n = rpp.count;
    let rpp_min = rpp.min();
    let rpp_mean = rpp.mean();
    let rpp_p50 = rpp.percentile(50.0);
    let rpp_p99 = rpp.percentile(99.0);
    let rpp_max = rpp.max();
    writeln!(
        jsonl,
        "{{\"type\":\"summary\",\"client\":\"rust\",\"messages\":{measured},\"duration_s\":{duration_s:.2},\
         \"throughput_msg_s\":{throughput_msg_s:.2},\"throughput_mib_s\":{throughput_mb_s:.2},\
         \"lat_min_ms\":{min},\"lat_avg_ms\":{avg:.2},\"lat_stddev_ms\":{stddev:.2},\"lat_p50_ms\":{p50},\"lat_p90_ms\":{p90},\
         \"lat_p95_ms\":{p95},\"lat_p99_ms\":{p99},\"lat_p999_ms\":{p999},\"lat_max_ms\":{max},\
         \"cpu_avg_pct\":{cpu_avg:.1},\"cpu_min_pct\":{cpu_min:.1},\"cpu_max_pct\":{cpu_max:.1},\
         \"rss_avg_mb\":{rss_avg:.1},\"rss_min_mb\":{rss_min:.1},\"rss_max_mb\":{rss_max:.1},\
         \"rpp_n\":{rpp_n},\"rpp_min\":{rpp_min},\"rpp_mean\":{rpp_mean:.2},\"rpp_p50\":{rpp_p50},\
         \"rpp_p99\":{rpp_p99},\"rpp_max\":{rpp_max}}}"
    )?;
    jsonl.flush()?;

    // The same summary in the shape (keys, units, `latency_ms`) of the
    // producer harnesses' results.json, which `cargo xtask perf-cloud` reads.
    // Not written when nothing was measured: zeros would read as a result.
    if let Some(path) = results_file.filter(|_| measured > 0) {
        let rss_avg_kib = rss_avg * 1024.0;
        fs::write(
            path,
            format!(
                concat!(
                    "{{\n",
                    "  \"test\": \"consumer\",\n",
                    "  \"client\": \"rust-consumer\",\n",
                    "  \"topic\": \"{topic}\",\n",
                    "  \"messages_measured\": {measured},\n",
                    "  \"duration_s\": {duration_s:.2},\n",
                    "  \"throughput_msg_s\": {throughput_msg_s:.2},\n",
                    "  \"throughput_mib_s\": {throughput_mb_s:.2},\n",
                    "  \"latency_ms\": {{\"min\": {min}, \"avg\": {avg:.2}, \"p50\": {p50}, ",
                    "\"p90\": {p90}, \"p95\": {p95}, \"p99\": {p99}, \"p999\": {p999}, ",
                    "\"max\": {max}}},\n",
                    "  \"cpu_avg_pct\": {cpu_avg:.2},\n",
                    "  \"rss_avg_kib\": {rss_avg_kib:.2}{verify}\n",
                    "}}\n"
                ),
                topic = topic,
                measured = measured,
                duration_s = duration_s,
                throughput_msg_s = throughput_msg_s,
                throughput_mb_s = throughput_mb_s,
                min = min,
                avg = avg,
                p50 = p50,
                p90 = p90,
                p95 = p95,
                p99 = p99,
                p999 = p999,
                max = max,
                cpu_avg = cpu_avg,
                rss_avg_kib = rss_avg_kib,
                verify = verifier.map_or(String::new(), |v| format!(
                    ",\n  \"verify\": {{\n    \"records\": {},\n    \"ones\": {},\n    \"failed\": {}\n  }}",
                    v.records, v.ones, v.failed
                )),
            ),
        )?;
    }

    // Human-readable summary alongside the JSONL.
    let mut md = File::create(run_dir.join("summary.md"))?;
    writeln!(md, "# Consumer E2E Latency — Rust\n")?;
    writeln!(md, "| metric | value |")?;
    writeln!(md, "|---|---|")?;
    writeln!(md, "| measured messages | {measured} |")?;
    writeln!(md, "| duration (s) | {duration_s:.2} |")?;
    writeln!(md, "| throughput (msg/s) | {throughput_msg_s:.0} |")?;
    writeln!(md, "| throughput (MiB/s) | {throughput_mb_s:.2} |")?;
    writeln!(md, "| latency min (ms) | {min} |")?;
    writeln!(md, "| latency avg (ms) | {avg:.2} |")?;
    writeln!(md, "| latency p50 (ms) | {p50} |")?;
    writeln!(md, "| latency p90 (ms) | {p90} |")?;
    writeln!(md, "| latency p95 (ms) | {p95} |")?;
    writeln!(md, "| latency p99 (ms) | {p99} |")?;
    writeln!(md, "| latency p99.9 (ms) | {p999} |")?;
    writeln!(md, "| latency max (ms) | {max} |")?;
    md.flush()
}

fn write_config(run_dir: &Path, args: &Args) -> std::io::Result<()> {
    let mut f = File::create(run_dir.join("config.json"))?;
    writeln!(
        f,
        "{{\"bootstrap\":\"{}\",\"topic\":\"{}\",\"group_id\":\"{}\",\"throughput_msg_s\":{},\
         \"duration_s\":{},\"message_size\":{},\"partitions\":{},\"warmup_messages\":{},\
         \"interval_s\":{},\"poll_timeout_ms\":{},\"produce\":{},\"compression_type\":{}}}",
        args.bootstrap,
        args.topic,
        args.group_id,
        args.throughput,
        args.duration_s,
        args.message_size,
        args.partitions,
        args.warmup_messages,
        args.interval_s,
        args.poll_timeout_ms,
        args.produce,
        args.compression_type
            .as_deref()
            .map_or("null".to_string(), |c| format!("\"{c}\"")),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The bits set over the slow per-byte path, as the reference.
    fn count_ones_bytewise(data: &[u8]) -> u64 {
        data.iter().map(|b| u64::from(b.count_ones())).sum()
    }

    #[test]
    fn count_ones_empty() {
        assert_eq!(count_ones(&[]), 0);
    }

    #[test]
    fn count_ones_shorter_than_a_word() {
        assert_eq!(count_ones(&[0xff, 0x01, 0x80]), 10);
    }

    #[test]
    fn count_ones_exact_words() {
        assert_eq!(count_ones(&[0xff; 16]), 128);
        let data: Vec<u8> = (0..64u8).collect();
        assert_eq!(count_ones(&data), count_ones_bytewise(&data));
    }

    #[test]
    fn count_ones_words_and_remainder() {
        assert_eq!(count_ones(&[0xff; 11]), 88);
        let data: Vec<u8> = (0..=255u8).cycle().take(1027).collect();
        assert_eq!(count_ones(&data), count_ones_bytewise(&data));
    }

    #[test]
    fn verifier_counts_missing_key_as_empty_and_negative_partitions() {
        let mut v = PolledRecordVerifier::default();
        let value = Bytes::from_static(&[0x0f, 0xf0, 0xff]);
        v.verify(0, None, Some(&value));
        v.verify(-1, Some(&Bytes::from_static(&[0x01])), None);
        assert_eq!((v.records, v.ones, v.failed), (2, 17, 1));
    }
}
