// Copyright 2026 Confluent Inc.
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

// What the C performance tests (producer_perf_test.c, consumer_perf_test.c)
// share: clocks, environment parsing, CPU / RSS sampling, the 1 ms latency
// histograms, the producer's per-window metrics.jsonl writer, the
// results.json writer and the SASL settings. Linux-only, as the tests are.

#ifndef PERF_COMMON_H
#define PERF_COMMON_H

#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#include <confluent_kafka.h>

// Wall-clock milliseconds since the Unix epoch (comparable with a record's
// CreateTime).
long perf_now_ms(void);

// CLOCK_MONOTONIC nanoseconds.
long perf_now_ns(void);

// The integer value of environment variable `name`. A value that is not a
// whole number in [min, max] exits the run with an error rather than fall back
// to a default (LIMIT_RPS=10k would otherwise run unlimited).
long perf_parse_env_long(const char *name, const char *value, long min, long max);

// The value of environment variable `name`, NULL when it is unset or empty.
const char *perf_env_opt(const char *name);

// Process CPU / RSS, sampled per interval, not a lifetime average.
//
// `/proc/self/stat` gives cumulative utime+stime in clock ticks; a sample
// diffs them over the time since the previous one, so it is the CPU% of that
// interval only (NOT the lifetime cputime/realtime average `ps -o %cpu`
// reports). RSS comes from `/proc/self/status` VmRSS. Mirrors the Rust
// ProcSampler of rust/tests/performance/producer_perf_test.rs and the
// ResourceSampler of rust/consumer-perf.
typedef struct {
    long prev_busy_ticks;
    long prev_time_ns;
} perf_ProcSampler;

// Starts the interval at "now" (also restarts it, as Rust's `reset()`).
void perf_proc_sampler_init(perf_ProcSampler *s);

// The CPU% (of one core) of the interval since the last call, plus the current
// RSS in bytes.
void perf_proc_sampler_sample(perf_ProcSampler *s, double *cpu_percent, long *rss_bytes);

// The p-th percentile (0.0..=1.0) in ms of a 1 ms histogram of `len` buckets,
// mirroring the Rust producer test's `percentile_from_hist`.
long perf_percentile_from_hist(const long *hist, size_t len, double p);

// The consumer's streaming latency histogram: 1 ms buckets from 0 to
// PERF_HISTOGRAM_MAX_MS, larger values in the last one, mirroring
// rust/consumer-perf's `LatencyHistogram` (and the records-per-poll
// distribution, with PERF_RPP_MAX buckets). The buckets are calloc'ed, so only
// the pages actually written become resident, and `reset` zeroes only the
// range written since the last reset.
#define PERF_HISTOGRAM_MAX_MS 600000L
#define PERF_RPP_MAX 100000L

typedef struct {
    uint64_t *buckets;
    long max_index;
    uint64_t count;
    // The sum of max(latency, 0).
    double sum;
    long min;
    long max;
    // Lowest and highest bucket written since `new` / `reset`.
    long lo;
    long hi;
} perf_Histogram;

void perf_histogram_init(perf_Histogram *h, long max_index);
void perf_histogram_free(perf_Histogram *h);
void perf_histogram_reset(perf_Histogram *h);
void perf_histogram_record(perf_Histogram *h, long value);
long perf_histogram_min(const perf_Histogram *h);
long perf_histogram_max(const perf_Histogram *h);
double perf_histogram_avg(const perf_Histogram *h);
double perf_histogram_stddev(const perf_Histogram *h);
// `pct` in 0..=100, as Rust's `percentile(pct)`.
long perf_histogram_percentile(const perf_Histogram *h, double pct);

// The producer's metrics.jsonl: one line per 1 s window, written by a thread of
// its own, with the window's latency (avg / max / total / count and the
// p50 / p90 / p99 / p999 of its 1 ms histogram), bytes, messages, CPU and RSS,
// and the measured interval's markers. CPU / RSS (and the depth of the
// producer's future queue, through `queue_depth`) are accumulated into the
// run summary over the measured interval only.
#define PERF_MAX_LATENCY_MS 10000

typedef struct {
    double total;
    long count;
    double max;
} perf_Bucket;

typedef struct {
    FILE *file;
    perf_Bucket latency;
    // Per-window latency histogram (ms resolution) for the p50/p90/p99/p999
    // percentiles emitted each window; reset on every rollover.
    long latency_pct_hist[PERF_MAX_LATENCY_MS + 2];
    perf_Bucket bytes;
    perf_Bucket messages;
    perf_Bucket rss;
    perf_Bucket cpu;
    long window_start_ms;
    long measurement_start_ms;
    long measurement_end_ms;
    pthread_t thread;
    bool running;
    pthread_mutex_t mutex;
    double last_cpu;
    double last_rss;
    long total_external_metrics;
    double total_cpu;
    double total_rss;
    // Future-queue (handoff) depth, sampled once per window over the measured
    // interval only — mirrors how total_cpu/total_rss are accumulated.
    long total_queue_samples;
    double total_queue_size;
    size_t max_queue_size;
    // The queue depth sampler, NULL when there is no queue to sample. Read
    // under `mutex`.
    size_t (*queue_depth)(void *ctx);
    void *queue_ctx;
    perf_ProcSampler sampler;
} perf_Metrics;

// Opens `path` (exits the run when it cannot) and starts the CPU / RSS
// baseline.
void perf_metrics_init(perf_Metrics *m, const char *path);
void perf_metrics_start_collecting(perf_Metrics *m);
// Joins the window thread and closes the file.
void perf_metrics_stop_collecting(perf_Metrics *m);
void perf_metrics_add_latency(perf_Metrics *m, double latency_ms);
void perf_metrics_add_bytes_sent(perf_Metrics *m, long bytes);
void perf_metrics_add_messages_sent(perf_Metrics *m, long messages);
void perf_metrics_set_measurement_start_ms(perf_Metrics *m, long ms);
void perf_metrics_set_measurement_end_ms(perf_Metrics *m, long ms);
// Sets (or, with NULL, clears) the queue depth sampler, under the lock, so a
// window never samples a queue being destroyed.
void perf_metrics_set_queue(perf_Metrics *m, size_t (*queue_depth)(void *ctx), void *ctx);
void perf_metrics_external_metrics_aggregations(perf_Metrics *m, double *average_cpu, double *average_rss);
void perf_metrics_queue_aggregations(perf_Metrics *m, double *average_queue_size, size_t *max_queue_size);
void perf_metrics_external_metrics_last_values(perf_Metrics *m, double *last_cpu, double *last_rss);

// The machine-readable results.json the producer harnesses and
// rust/consumer-perf write, which `cargo xtask perf-cloud` reads.
typedef struct {
    // "producer" or "consumer".
    const char *test;
    const char *client;
    const char *topic;
    long messages_measured;
    double duration_s;
    double throughput_msg_s;
    double throughput_mib_s;
    // Written with two decimals, or as whole numbers with `integral_min_max`
    // (rust/consumer-perf's histogram min / max).
    double latency_min;
    double latency_avg;
    double latency_max;
    bool integral_min_max;
    long p50;
    long p90;
    long p95;
    long p99;
    long p999;
    double cpu_avg_pct;
    double rss_avg_kib;
    // The producer's effective `buffer.memory.allocation.strategy`, or NULL
    // to leave the key out.
    const char *buffer_memory_allocation_strategy;
} perf_Results;

// Writes `r` to `path`; false (after logging) when it could not.
bool perf_write_results(const char *path, const perf_Results *r);

// The SASL settings from SECURITY_PROTOCOL, SASL_MECHANISM, SASL_USERNAME and
// SASL_PASSWORD, read as the Rust producer test reads them: an empty value is
// unset.
typedef struct {
    const char *security_protocol;
    const char *sasl_mechanism;
    const char *sasl_username;
    const char *sasl_password;
    // SECURITY_PROTOCOL is SASL_PLAINTEXT or SASL_SSL and the three others
    // are set.
    bool sasl_enabled;
    // The PLAIN `sasl.jaas.config` of the credentials, when enabled.
    char jaas_config[512];
} perf_Security;

void perf_security_from_env(perf_Security *s);

// Puts into `props` (which borrows the strings, so `s` must outlive it) the
// Rust client's SASL settings, `security.protocol`, `sasl.mechanism` and
// `sasl.jaas.config`, when SASL is enabled, and, when `ssl_ca_location` is not
// NULL, the PEM trust store at that path.
void perf_put_security(kafka_Map_t *props, const perf_Security *s, const char *ssl_ca_location);

// SOCKET_BUFFER_BYTES (C only): the socket send and receive buffer size of
// every client the harness creates, the load producer included; unset leaves
// each client's default. -1 is the operating system's default, which librdkafka
// spells 0. Exits with status 2 when the value is not an integer.
//
// The value for the C binding's `send.buffer.bytes` / `receive.buffer.bytes`,
// or NULL when unset.
const char *perf_socket_buffer_bytes(void);

// Puts the C binding's `send.buffer.bytes` and `receive.buffer.bytes` into
// `props` when SOCKET_BUFFER_BYTES is set.
void perf_put_socket_buffers(kafka_Map_t *props);

// The value for librdkafka's `socket.send.buffer.bytes` /
// `socket.receive.buffer.bytes` (-1 mapped to 0), or NULL when unset.
const char *perf_v2_socket_buffer_bytes(void);

// What an admin request on one topic came to.
typedef enum {
    PERF_TOPIC_DONE,
    // Already absent (a delete) or already present (a create).
    PERF_TOPIC_ALREADY,
    PERF_TOPIC_FAILED,
} perf_TopicOutcome;

// A C admin client over `props`, NULL (after logging the error) when it could
// not be created.
kafka_admin_Admin_t *perf_admin_new(const kafka_Map_t *props);

// Closes the admin client, runs the callbacks the close left queued until
// `__pending_callbacks` reads 0, then destroys it.
void perf_admin_close(kafka_admin_Admin_t *admin);

// Deletes `topic`; on PERF_TOPIC_FAILED `message` holds the error.
perf_TopicOutcome perf_admin_delete_topic(const kafka_admin_Admin_t *admin, const char *topic, char *message,
                                          size_t size);

// Creates `topic` with `partitions` (-1 for the broker default), the broker's
// default replication factor and `configs` (NULL for none); on
// PERF_TOPIC_FAILED `message` holds the error.
perf_TopicOutcome perf_admin_create_topic(const kafka_admin_Admin_t *admin, const char *topic, int32_t partitions,
                                          const kafka_Map_t *configs, char *message, size_t size);

#endif
