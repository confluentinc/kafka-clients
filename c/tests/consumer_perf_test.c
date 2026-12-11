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

// Consumer end-to-end latency / CPU / memory benchmark for the C bindings.
//
//   * CLIENT_VERSION=3 -> Rust client C bindings (default; client under test)
//   * CLIENT_VERSION=2 -> librdkafka (reference baseline), compiled in only when
//     CMake finds librdkafka (HAVE_RDKAFKA); without it CLIENT_VERSION=2 fails
//
// It takes the flags of the Rust consumer benchmark rust/consumer-perf, with
// its defaults and meanings, follows its steps and writes its output: the
// `[interval …]` lines, the SUMMARY block, and under
// <results-dir>/<group-id>/ metrics.jsonl, summary.md and config.json, plus
// --results-file in the shape `cargo xtask perf-cloud` reads. Keep the two in
// sync. The steps:
//
//   1. Create the topic with the C admin client (--partitions, retention.ms,
//      segment.bytes), best effort; --no-create-topic skips it.
//   2. Subscribe and wait for the assignment (KIP-848, `group.protocol=consumer`,
//      `enable.auto.commit=true`), within --join-timeout.
//   3. Settle to the live edge: poll until two polls in a row are empty.
//   4. Start the load: a child process, this binary run again with the hidden
//      --load-only flag, producing with the C binding's (v3) producer, for
//      both backends, at --throughput records/s (--peak: unbounded),
//      --message-size bytes, acks=1, --compression-type; --no-produce leaves
//      it to another process. The load runs outside the measured process, so
//      the CPU and RSS samples, and --peak, are the consumer's alone, and v2
//      and v3 consume the same load. The child exits when the parent stops it
//      (SIGTERM, SIGKILL after a grace period) or dies (its stdin, a pipe from
//      the parent, reaches end of file; on Linux also PR_SET_PDEATHSIG).
//   5. Measure: skip --warmup-messages records, then take each record's
//      latency, the wall clock of its poll minus its CreateTime, into 1 ms
//      buckets, the records-per-poll distribution, and CPU and RSS every
//      --interval seconds, for --duration seconds.
//
// Without --bootstrap it is the smoke run against the compose broker of
// c/tests/performance/docker-compose.yml (127.0.0.1:PERF_KAFKA_PORT, 19092 by
// default), at --throughput 100 for --duration 10 with --warmup-messages 0 and
// --p99-limit-ms 70, each unless given; with it, the benchmark with the Rust
// harness's defaults. --p99-limit-ms (0 = off, the default) fails the run when
// the measured p99 exceeds it. Besides --client-config, the clients also take
// the SASL settings of SECURITY_PROTOCOL / SASL_MECHANISM / SASL_USERNAME /
// SASL_PASSWORD, as the C producer test does.

#include <confluent_kafka.h>
#ifdef HAVE_RDKAFKA
#include <librdkafka/rdkafka.h>
#endif
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <spawn.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#ifdef __linux__
#include <sys/prctl.h>
#endif

#include "perf_common.h"

extern char **environ;

// --------------------------------------------------------------------------
// Arguments
// --------------------------------------------------------------------------

#define MAX_CLIENT_CONFIG 64

typedef struct {
    const char *bootstrap;
    const char *topic;
    const char *group_id;
    uint64_t throughput;
    uint64_t duration_s;
    uint64_t message_size;
    uint32_t partitions;
    uint64_t warmup_messages;
    uint64_t interval_s;
    uint64_t poll_timeout_ms;
    uint64_t join_timeout_s;
    const char *offset_reset;
    const char *results_dir;
    bool produce;
    bool create_topic;
    bool verbose;
    bool peak;
    int64_t retention_ms;
    bool has_num_records;
    uint64_t num_records;
    // The fetch overrides; NULL keeps the client default.
    const char *fetch_min_bytes;
    const char *fetch_max_wait_ms;
    const char *max_partition_fetch_bytes;
    const char *fetch_max_bytes;
    const char *max_poll_records;
    const char *client_config;
    const char *compression_type;
    const char *results_file;
    // 0 = off.
    uint64_t p99_limit_ms;
    // No --bootstrap: the smoke run.
    bool smoke;
    // The hidden --load-only: run only the load producer (the child process
    // the measuring parent starts).
    bool load_only;
} args_t;

// The --client-config entries, `key=value` lines.
static char *client_config_keys[MAX_CLIENT_CONFIG];
static char *client_config_values[MAX_CLIENT_CONFIG];
static int client_config_count = 0;

static int CLIENT_VERSION = 3;
// The SASL settings of SECURITY_PROTOCOL, SASL_MECHANISM, SASL_USERNAME and
// SASL_PASSWORD, which the C test also reads (as the C producer test and
// librdkafka_e2e do), for a librdkafka client, which cannot read the Java-form
// --client-config file perf-cloud writes.
static perf_Security security;

static void print_usage(void) {
    fprintf(stderr,
            "Consumer e2e-latency benchmark (C Kafka consumer)\n\n"
            "USAGE: consumer_perf_test [OPTIONS]\n\n"
            "OPTIONS:\n"
            "  -b, --bootstrap <HOST:PORT>   Bootstrap servers (default: the smoke run against the compose broker,\n"
            "                                127.0.0.1:$PERF_KAFKA_PORT)\n"
            "  -t, --topic <NAME>            Topic (default: consumer-perf-bench)\n"
            "  -g, --group-id <ID>           Consumer group id (default: consumer-perf-<ts>)\n"
            "  -r, --throughput <MSG/S>      Producer target throughput (default: 50000; smoke run 100)\n"
            "  -d, --duration <SECONDS>      Measurement window after warmup (default: 60; smoke run 10)\n"
            "      --message-size <BYTES>    Record size for the producer (default: 1024)\n"
            "      --partitions <N>          Partitions when creating the topic (default: 8)\n"
            "  -w, --warmup-messages <N>     Records to skip before measuring, 0 for none (default: 5000; smoke run 0)\n"
            "      --interval <SECONDS>      Metric reporting interval (default: 5)\n"
            "      --poll-timeout-ms <MS>    poll() timeout (default: 500)\n"
            "      --join-timeout <SECONDS>  Max wait for partition assignment (default: 120)\n"
            "      --offset-reset <latest|earliest>  auto.offset.reset (default: latest)\n"
            "      --results-dir <DIR>       Output dir (default: consumer-perf/results)\n"
            "      --no-produce              Don't launch a producer (drive it externally)\n"
            "      --no-create-topic         Don't create/verify the topic\n"
            "      --peak                    Run the producer unbounded; saturates the consumer\n"
            "      --retention-ms <MS>       Topic retention.ms at create time (default: 3600000; lower bounds disk "
            "under peak)\n"
            "      --num-records <N>         Override the producer's record count (default: "
            "throughput×(duration+30)+warmup)\n"
            "      --fetch-min-bytes <N>     fetch.min.bytes (client default 1)\n"
            "      --fetch-max-wait-ms <N>   fetch.max.wait.ms (client default 500)\n"
            "      --max-partition-fetch-bytes <N>  max.partition.fetch.bytes (client default 1MB)\n"
            "      --fetch-max-bytes <N>     fetch.max.bytes (client default 50MB)\n"
            "      --max-poll-records <N>    max.poll.records (client default 500)\n"
            "      --compression-type <CODEC>  Producer compression.type: none|gzip|snappy|lz4|zstd (default: producer "
            "default)\n"
            "      --client-config <FILE>    Client properties file (e.g. SASL), also given to the producer\n"
            "      --results-file <FILE>     Also write the summary as results.json (perf-cloud's shape)\n"
            "      --p99-limit-ms <MS>       Fail when the p99 latency exceeds it, 0 for no limit (default: 0; smoke "
            "run 70)\n"
            "  -v, --verbose                 Log every poll (record counts / heartbeats)\n\n"
            "CLIENT_VERSION=3 (default) runs the Rust client's C bindings, CLIENT_VERSION=2 librdkafka.\n");
}

// Parses an unsigned flag value; exits with Rust's message on a bad one.
static uint64_t parse_u64(const char *flag, const char *value, uint64_t max) {
    char *end = NULL;
    errno = 0;
    unsigned long long v = strtoull(value, &end, 10);
    if (errno != 0 || end == value || *end != '\0' || value[0] == '-' || v > max) {
        fprintf(stderr, "error: invalid value '%s' for %s\n\n", value, flag);
        print_usage();
        exit(2);
    }
    return (uint64_t)v;
}

static int64_t parse_i64(const char *flag, const char *value) {
    char *end = NULL;
    errno = 0;
    long long v = strtoll(value, &end, 10);
    if (errno != 0 || end == value || *end != '\0') {
        fprintf(stderr, "error: invalid value '%s' for %s\n\n", value, flag);
        print_usage();
        exit(2);
    }
    return (int64_t)v;
}

// A numeric fetch override, checked as Rust parses it (i64) and kept as text.
static const char *parse_i64_text(const char *flag, const char *value) {
    parse_i64(flag, value);
    return value;
}

static void parse_args(int argc, char **argv, args_t *a) {
    static char group_id[64];
    snprintf(group_id, sizeof group_id, "consumer-perf-%ld", perf_now_ms());
    *a = (args_t){
        .bootstrap = NULL,
        .topic = "consumer-perf-bench",
        .group_id = group_id,
        .throughput = 50000,
        .duration_s = 60,
        .message_size = 1024,
        .partitions = 8,
        .warmup_messages = 5000,
        .interval_s = 5,
        .poll_timeout_ms = 500,
        .join_timeout_s = 120,
        .offset_reset = "latest",
        .results_dir = "consumer-perf/results",
        .produce = true,
        .create_topic = true,
        .retention_ms = 3600000,
        .p99_limit_ms = 0,
    };
    bool throughput_given = false, duration_given = false, warmup_given = false, p99_given = false;
    for (int i = 1; i < argc; i++) {
        const char *arg = argv[i];
#define NEXT()                                                                                                         \
    (i + 1 < argc ? argv[++i]                                                                                          \
                  : (fprintf(stderr, "error: missing value for %s\n\n", arg), print_usage(), exit(2), (char *)NULL))
#define IS(x) (strcmp(arg, (x)) == 0)
        if (IS("--bootstrap") || IS("-b")) {
            a->bootstrap = NEXT();
        } else if (IS("--topic") || IS("-t")) {
            a->topic = NEXT();
        } else if (IS("--group-id") || IS("-g")) {
            a->group_id = NEXT();
        } else if (IS("--throughput") || IS("-r")) {
            a->throughput = parse_u64(arg, NEXT(), UINT64_MAX);
            throughput_given = true;
        } else if (IS("--duration") || IS("-d")) {
            a->duration_s = parse_u64(arg, NEXT(), UINT64_MAX);
            duration_given = true;
        } else if (IS("--message-size")) {
            a->message_size = parse_u64(arg, NEXT(), INT32_MAX);
        } else if (IS("--partitions")) {
            a->partitions = (uint32_t)parse_u64(arg, NEXT(), UINT32_MAX);
        } else if (IS("--warmup-messages") || IS("-w")) {
            a->warmup_messages = parse_u64(arg, NEXT(), UINT64_MAX);
            warmup_given = true;
        } else if (IS("--interval")) {
            a->interval_s = parse_u64(arg, NEXT(), UINT64_MAX);
        } else if (IS("--poll-timeout-ms")) {
            a->poll_timeout_ms = parse_u64(arg, NEXT(), INT32_MAX);
        } else if (IS("--join-timeout")) {
            a->join_timeout_s = parse_u64(arg, NEXT(), UINT64_MAX);
        } else if (IS("--offset-reset")) {
            a->offset_reset = NEXT();
        } else if (IS("--results-dir")) {
            a->results_dir = NEXT();
        } else if (IS("--no-produce")) {
            a->produce = false;
        } else if (IS("--no-create-topic")) {
            a->create_topic = false;
        } else if (IS("--verbose") || IS("-v")) {
            a->verbose = true;
        } else if (IS("--peak")) {
            a->peak = true;
        } else if (IS("--retention-ms")) {
            a->retention_ms = parse_i64(arg, NEXT());
        } else if (IS("--num-records")) {
            a->num_records = parse_u64(arg, NEXT(), UINT64_MAX);
            a->has_num_records = true;
        } else if (IS("--fetch-min-bytes")) {
            a->fetch_min_bytes = parse_i64_text(arg, NEXT());
        } else if (IS("--fetch-max-wait-ms")) {
            a->fetch_max_wait_ms = parse_i64_text(arg, NEXT());
        } else if (IS("--max-partition-fetch-bytes")) {
            a->max_partition_fetch_bytes = parse_i64_text(arg, NEXT());
        } else if (IS("--fetch-max-bytes")) {
            a->fetch_max_bytes = parse_i64_text(arg, NEXT());
        } else if (IS("--max-poll-records")) {
            a->max_poll_records = parse_i64_text(arg, NEXT());
        } else if (IS("--client-config")) {
            a->client_config = NEXT();
        } else if (IS("--compression-type")) {
            const char *codec = NEXT();
            // The load generator's output is discarded, so reject a typo here.
            if (strcmp(codec, "none") != 0 && strcmp(codec, "gzip") != 0 && strcmp(codec, "snappy") != 0 &&
                strcmp(codec, "lz4") != 0 && strcmp(codec, "zstd") != 0) {
                fprintf(stderr,
                        "error: invalid --compression-type '%s' (expected one of: none, gzip, snappy, lz4, zstd)\n\n",
                        codec);
                print_usage();
                exit(2);
            }
            a->compression_type = codec;
        } else if (IS("--results-file")) {
            a->results_file = NEXT();
        } else if (IS("--p99-limit-ms")) {
            a->p99_limit_ms = parse_u64(arg, NEXT(), UINT64_MAX);
            p99_given = true;
        } else if (IS("--load-only")) {
            a->load_only = true;
        } else if (IS("--help") || IS("-h")) {
            print_usage();
            exit(0);
        } else {
            fprintf(stderr, "error: unknown argument: %s\n\n", arg);
            print_usage();
            exit(2);
        }
#undef IS
#undef NEXT
    }
    if (a->bootstrap == NULL && !a->load_only) {
        // The smoke run: the compose broker, short, rate-limited and
        // latency-asserted, each setting given explicitly keeping its value.
        static char bootstrap[64];
        const char *port = perf_env_opt("PERF_KAFKA_PORT");
        snprintf(bootstrap, sizeof bootstrap, "127.0.0.1:%s", port != NULL ? port : "19092");
        a->bootstrap = bootstrap;
        a->smoke = true;
        if (!throughput_given) a->throughput = 100;
        if (!duration_given) a->duration_s = 10;
        if (!warmup_given) a->warmup_messages = 0;
        if (!p99_given) a->p99_limit_ms = 70;
    }
}

// Reads --client-config: `key=value` lines, `#` comments and blank lines
// skipped, both sides trimmed.
static bool load_client_config(const char *path, char *error, size_t size) {
    FILE *f = fopen(path, "r");
    if (f == NULL) {
        snprintf(error, size, "failed to read --client-config %s: %s", path, strerror(errno));
        return false;
    }
    char line[4096];
    while (fgets(line, sizeof line, f) != NULL) {
        char *l = line;
        while (*l == ' ' || *l == '\t') l++;
        char *end = l + strlen(l);
        while (end > l && (end[-1] == '\n' || end[-1] == '\r' || end[-1] == ' ' || end[-1] == '\t')) *--end = '\0';
        if (*l == '\0' || *l == '#') continue;
        char *eq = strchr(l, '=');
        if (eq == NULL) continue;
        char *k_end = eq;
        while (k_end > l && (k_end[-1] == ' ' || k_end[-1] == '\t')) k_end--;
        *k_end = '\0';
        char *v = eq + 1;
        while (*v == ' ' || *v == '\t') v++;
        if (client_config_count == MAX_CLIENT_CONFIG) {
            snprintf(error, size, "--client-config %s: more than %d entries", path, MAX_CLIENT_CONFIG);
            fclose(f);
            return false;
        }
        client_config_keys[client_config_count] = strdup(l);
        client_config_values[client_config_count] = strdup(v);
        client_config_count++;
    }
    fclose(f);
    return true;
}

// --------------------------------------------------------------------------
// Backends
// --------------------------------------------------------------------------

// DO_VERIFY=True (the default, on only for exactly `True`): each polled
// record's key and value are read, counting the bits set, and its partition
// is checked not to be negative, as the Rust harness's PolledRecordVerifier
// does; every polled record is verified, the warmup's included.
static bool do_verify = true;
static uint64_t verify_records = 0;
static uint64_t verify_ones = 0;
static uint64_t verify_failed = 0;

static uint64_t count_ones(const uint8_t *data, size_t len) {
    uint64_t ones = 0;
    size_t i = 0;
    for (; i + 8 <= len; i += 8) {
        uint64_t word;
        memcpy(&word, data + i, 8);
        ones += (uint64_t)__builtin_popcountll(word);
    }
    for (; i < len; i++) ones += (uint64_t)__builtin_popcount(data[i]);
    return ones;
}

static void verify_record(int32_t partition, const uint8_t *key, size_t key_len, const uint8_t *value,
                          size_t value_len) {
    verify_records++;
    if (partition < 0) verify_failed++;
    if (key != NULL) verify_ones += count_ones(key, key_len);
    if (value != NULL) verify_ones += count_ones(value, value_len);
}

// The record timestamps of one poll, reused across polls.
typedef struct {
    int64_t *timestamps;
    size_t capacity;
} batch_t;

static void batch_reserve(batch_t *b, size_t n) {
    if (n <= b->capacity) return;
    size_t capacity = b->capacity ? b->capacity : 1024;
    while (capacity < n) capacity *= 2;
    b->timestamps = realloc(b->timestamps, capacity * sizeof(int64_t));
    if (b->timestamps == NULL) abort();
    b->capacity = capacity;
}

typedef struct {
    // Creates the consumer; false with `error` set on failure.
    bool (*create)(const args_t *a, char *error, size_t size);
    bool (*subscribe)(const char *topic, char *error, size_t size);
    // Polls once: the record count (their timestamps in `b`), or -1 with
    // `error` set.
    long (*poll)(uint64_t timeout_ms, batch_t *b, char *error, size_t size);
    // The number of assigned partitions.
    long (*assignment)(void);
    // Closes the consumer; false with `error` set when the close failed. The
    // consumer is released either way.
    bool (*close)(char *error, size_t size);
    const char *name;
    const char *client;
} backend_t;

static void copy_error(kafka_common_Error_t *error, char *out, size_t size) {
    const char *text = kafka_common_Error_message(error);
    snprintf(out, size, "%s", text != NULL ? text : "unknown error");
    kafka_common_Error_destroy(error);
}

// ---- v3: the Rust client's C bindings ------------------------------------

static kafka_consumer_KafkaConsumer_t *v3_kafka_consumer = NULL;
static kafka_consumer_Consumer_t *v3_consumer = NULL;

static bool v3_create(const args_t *a, char *error, size_t size) {
    // The map borrows its strings, which outlive ConsumerConfig_new.
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, (void *)"bootstrap.servers", (void *)a->bootstrap);
    perf_put_security(props, &security, NULL);
    perf_put_socket_buffers(props);
    if (a->fetch_min_bytes) kafka_Map_put(props, (void *)"fetch.min.bytes", (void *)a->fetch_min_bytes);
    if (a->fetch_max_wait_ms) kafka_Map_put(props, (void *)"fetch.max.wait.ms", (void *)a->fetch_max_wait_ms);
    if (a->max_partition_fetch_bytes) {
        kafka_Map_put(props, (void *)"max.partition.fetch.bytes", (void *)a->max_partition_fetch_bytes);
    }
    if (a->fetch_max_bytes) kafka_Map_put(props, (void *)"fetch.max.bytes", (void *)a->fetch_max_bytes);
    if (a->max_poll_records) kafka_Map_put(props, (void *)"max.poll.records", (void *)a->max_poll_records);
    for (int i = 0; i < client_config_count; i++) {
        kafka_Map_put(props, client_config_keys[i], client_config_values[i]);
    }
    kafka_Map_put(props, (void *)"client.id", (void *)"consumer-perf");
    kafka_Map_put(props, (void *)"group.id", (void *)a->group_id);
    kafka_Map_put(props, (void *)"group.protocol", (void *)"consumer");
    kafka_Map_put(props, (void *)"auto.offset.reset", (void *)a->offset_reset);
    kafka_Map_put(props, (void *)"enable.auto.commit", (void *)"true");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_ConsumerConfig_t *config = kafka_consumer_ConsumerConfig_new(props, &err);
    kafka_Map_destroy(props);
    if (err != NULL) {
        copy_error(err, error, size);
        return false;
    }
    // NULL deserializers: the key and value stay bytes, never read.
    v3_kafka_consumer = kafka_consumer_KafkaConsumer_new(config, NULL, NULL, &err);
    kafka_consumer_ConsumerConfig_destroy(config);
    if (err != NULL) {
        copy_error(err, error, size);
        return false;
    }
    v3_consumer = kafka_consumer_KafkaConsumer__as_Consumer(v3_kafka_consumer);
    return true;
}

static bool v3_subscribe(const char *topic, char *error, size_t size) {
    kafka_List_t *topics = kafka_List_new();
    kafka_List_add(topics, (void *)topic);
    kafka_common_Error_t *err = NULL;
    kafka_consumer_Consumer_subscribe_with_topics(v3_consumer, topics, NULL, &err);
    kafka_List_destroy(topics);
    if (err != NULL) {
        copy_error(err, error, size);
        return false;
    }
    return true;
}

static long v3_poll(uint64_t timeout_ms, batch_t *b, char *error, size_t size) {
    kafka_common_Error_t *err = NULL;
    kafka_consumer_ConsumerRecords_t *records = kafka_consumer_Consumer_poll(v3_consumer, (int64_t)timeout_ms, NULL, &err);
    if (err != NULL) {
        copy_error(err, error, size);
        return -1;
    }
    long n = kafka_consumer_ConsumerRecords_count(records);
    if (n > 0) {
        batch_reserve(b, (size_t)n);
        long at = 0;
        kafka_List_t *partitions = kafka_consumer_ConsumerRecords_partitions(records);
        for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
            kafka_List_t *partition_records =
                kafka_consumer_ConsumerRecords_records_with_partition(records, kafka_List_get(partitions, i));
            for (int32_t j = 0; j < kafka_List_size(partition_records) && at < n; j++) {
                const kafka_consumer_ConsumerRecord_t *record = kafka_List_get(partition_records, j);
                if (do_verify) {
                    // A NULL deserializer: the key and value are `kafka_Bytes_t *`
                    // views of the fetch buffer, never copies.
                    const kafka_Bytes_t *key = kafka_consumer_ConsumerRecord_key(record);
                    const kafka_Bytes_t *value = kafka_consumer_ConsumerRecord_value(record);
                    verify_record(kafka_consumer_ConsumerRecord_partition(record), key ? key->data : NULL,
                                  key ? (size_t)key->len : 0, value ? value->data : NULL,
                                  value ? (size_t)value->len : 0);
                }
                b->timestamps[at++] = kafka_consumer_ConsumerRecord_timestamp(record);
            }
            kafka_List_destroy(partition_records);
        }
        kafka_List_destroy(partitions);
        n = at;
    }
    kafka_consumer_ConsumerRecords_destroy(records);
    return n;
}

static long v3_assignment(void) {
    kafka_common_Error_t *err = NULL;
    kafka_List_t *assignment = kafka_consumer_Consumer_assignment(v3_consumer, &err);
    if (err != NULL) {
        kafka_common_Error_destroy(err);
        return 0;
    }
    long n = kafka_List_size(assignment);
    kafka_List_destroy(assignment);
    return n;
}

static bool v3_close(char *error, size_t size) {
    kafka_common_Error_t *err = NULL;
    kafka_consumer_Consumer_close(v3_consumer, NULL, &err);
    // `_destroy` runs no callback, and must not run inside one: the close
    // returned, so the consumer calls none any more.
    kafka_consumer_KafkaConsumer_destroy(v3_kafka_consumer);
    v3_kafka_consumer = NULL;
    v3_consumer = NULL;
    if (err != NULL) {
        copy_error(err, error, size);
        return false;
    }
    return true;
}

static const backend_t V3 = {
    .create = v3_create,
    .subscribe = v3_subscribe,
    .poll = v3_poll,
    .assignment = v3_assignment,
    .close = v3_close,
    .name = "C Kafka Consumer (v3, Rust client C bindings)",
    .client = "rust-c-ffi",
};

// ---- The load producer: the C binding's (v3), for both backends -----------

static kafka_producer_KafkaProducer_t *load_kafka_producer = NULL;
static const kafka_producer_Producer_t *load_producer = NULL;

// The load producer's properties: bootstrap, the --client-config entries, then
// acks=1 and the compression.
static kafka_Map_t *load_producer_props(const args_t *a) {
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, (void *)"bootstrap.servers", (void *)a->bootstrap);
    perf_put_security(props, &security, NULL);
    perf_put_socket_buffers(props);
    for (int i = 0; i < client_config_count; i++) {
        kafka_Map_put(props, client_config_keys[i], client_config_values[i]);
    }
    kafka_Map_put(props, (void *)"acks", (void *)"1");
    if (a->compression_type) kafka_Map_put(props, (void *)"compression.type", (void *)a->compression_type);
    return props;
}

static bool load_producer_create(const args_t *a, char *error, size_t size) {
    kafka_Map_t *props = load_producer_props(a);
    kafka_Map_put(props, (void *)"client.id", (void *)"consumer-perf-load");
    kafka_common_Error_t *err = NULL;
    kafka_producer_ProducerConfig_t *config = kafka_producer_ProducerConfig_new(props, &err);
    kafka_Map_destroy(props);
    if (err != NULL) {
        copy_error(err, error, size);
        return false;
    }
    // NULL serializers: the value is a `kafka_Bytes_t` view.
    load_kafka_producer = kafka_producer_KafkaProducer_new(config, NULL, NULL, &err);
    kafka_producer_ProducerConfig_destroy(config);
    if (err != NULL) {
        copy_error(err, error, size);
        return false;
    }
    load_producer = kafka_producer_KafkaProducer__as_Producer(load_kafka_producer);
    return true;
}

static bool load_producer_send(const char *topic, const uint8_t *value, size_t len, char *error, size_t size) {
    kafka_Bytes_t bytes = {value, (int32_t)len};
    kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_new(topic, &bytes);
    kafka_common_Error_t *err = NULL;
    // The send reads the record before it returns; its outcome is not
    // waited for, so the future is released at once.
    kafka_common_KafkaFuture_t *future = kafka_producer_Producer_send(load_producer, record, NULL, &err);
    kafka_producer_ProducerRecord_destroy(record);
    if (future != NULL) kafka_common_KafkaFuture_destroy(future);
    if (err != NULL) {
        copy_error(err, error, size);
        return false;
    }
    return true;
}

// ---- v2: librdkafka --------------------------------------------------------

#ifdef HAVE_RDKAFKA
static rd_kafka_t *v2_rk = NULL;
static rd_kafka_queue_t *v2_queue = NULL;
static rd_kafka_message_t **v2_messages = NULL;
static size_t v2_max_batch = 500;

// KIP-848 uses the COOPERATIVE protocol, which needs the incremental APIs.
static void v2_rebalance_cb(rd_kafka_t *rk, rd_kafka_resp_err_t err, rd_kafka_topic_partition_list_t *partitions,
                            void *opaque) {
    (void)opaque;
    const char *proto = rd_kafka_rebalance_protocol(rk);
    bool cooperative = proto != NULL && strcmp(proto, "COOPERATIVE") == 0;
    if (err == RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS) {
        if (cooperative)
            rd_kafka_incremental_assign(rk, partitions);
        else
            rd_kafka_assign(rk, partitions);
    } else if (cooperative) {
        rd_kafka_incremental_unassign(rk, partitions);
    } else {
        rd_kafka_assign(rk, NULL);
    }
}

static bool v2_set(rd_kafka_conf_t *conf, const char *k, const char *v, char *error, size_t size) {
    char errstr[512];
    if (rd_kafka_conf_set(conf, k, v, errstr, sizeof errstr) != RD_KAFKA_CONF_OK) {
        snprintf(error, size, "%s: %s", k, errstr);
        return false;
    }
    return true;
}

// The SASL settings, under librdkafka's names.
static bool v2_set_security(rd_kafka_conf_t *conf, char *error, size_t size) {
    if (!security.sasl_enabled) return true;
    return v2_set(conf, "security.protocol", security.security_protocol, error, size) &&
           v2_set(conf, "sasl.mechanism", security.sasl_mechanism, error, size) &&
           v2_set(conf, "sasl.username", security.sasl_username, error, size) &&
           v2_set(conf, "sasl.password", security.sasl_password, error, size);
}

static bool v2_create(const args_t *a, char *error, size_t size) {
    rd_kafka_conf_t *conf = rd_kafka_conf_new();
    // librdkafka's names for the fetch settings; it has no max.poll.records,
    // which sizes the batch drained per poll instead.
    bool ok = v2_set(conf, "bootstrap.servers", a->bootstrap, error, size) && v2_set_security(conf, error, size);
    const char *socket_buffer_bytes = perf_v2_socket_buffer_bytes();
    if (ok && socket_buffer_bytes) {
        ok = v2_set(conf, "socket.send.buffer.bytes", socket_buffer_bytes, error, size) &&
             v2_set(conf, "socket.receive.buffer.bytes", socket_buffer_bytes, error, size);
    }
    if (ok && a->fetch_min_bytes) ok = v2_set(conf, "fetch.min.bytes", a->fetch_min_bytes, error, size);
    if (ok && a->fetch_max_wait_ms) ok = v2_set(conf, "fetch.wait.max.ms", a->fetch_max_wait_ms, error, size);
    if (ok && a->max_partition_fetch_bytes) {
        ok = v2_set(conf, "fetch.message.max.bytes", a->max_partition_fetch_bytes, error, size);
    }
    if (ok && a->fetch_max_bytes) ok = v2_set(conf, "fetch.max.bytes", a->fetch_max_bytes, error, size);
    for (int i = 0; ok && i < client_config_count; i++) {
        ok = v2_set(conf, client_config_keys[i], client_config_values[i], error, size);
    }
    if (ok) ok = v2_set(conf, "client.id", "consumer-perf", error, size);
    if (ok) ok = v2_set(conf, "group.id", a->group_id, error, size);
    if (ok) ok = v2_set(conf, "group.protocol", "consumer", error, size);
    if (ok) ok = v2_set(conf, "auto.offset.reset", a->offset_reset, error, size);
    if (ok) ok = v2_set(conf, "enable.auto.commit", "true", error, size);
    if (!ok) {
        rd_kafka_conf_destroy(conf);
        return false;
    }
    rd_kafka_conf_set_rebalance_cb(conf, v2_rebalance_cb);
    char errstr[512];
    v2_rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof errstr);
    if (v2_rk == NULL) {
        rd_kafka_conf_destroy(conf);
        snprintf(error, size, "%s", errstr);
        return false;
    }
    rd_kafka_poll_set_consumer(v2_rk);
    v2_queue = rd_kafka_queue_get_consumer(v2_rk);
    if (a->max_poll_records) v2_max_batch = (size_t)strtoul(a->max_poll_records, NULL, 10);
    if (v2_max_batch == 0) v2_max_batch = 1;
    v2_messages = calloc(v2_max_batch, sizeof *v2_messages);
    if (v2_messages == NULL) abort();
    return true;
}

static bool v2_subscribe(const char *topic, char *error, size_t size) {
    rd_kafka_topic_partition_list_t *topics = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(topics, topic, RD_KAFKA_PARTITION_UA);
    rd_kafka_resp_err_t err = rd_kafka_subscribe(v2_rk, topics);
    rd_kafka_topic_partition_list_destroy(topics);
    if (err) {
        snprintf(error, size, "%s", rd_kafka_err2str(err));
        return false;
    }
    return true;
}

// Waits up to the timeout for the first message, then drains, without
// waiting, what is already buffered, up to the batch size: a poll returns
// what is available, as the Rust consumer's does.
static long v2_poll(uint64_t timeout_ms, batch_t *b, char *error, size_t size) {
    ssize_t n = rd_kafka_consume_batch_queue(v2_queue, (int)timeout_ms, v2_messages, 1);
    if (n > 0 && v2_max_batch > 1) {
        ssize_t more = rd_kafka_consume_batch_queue(v2_queue, 0, v2_messages + n, v2_max_batch - 1);
        if (more > 0) n += more;
    }
    if (n < 0) {
        snprintf(error, size, "%s", rd_kafka_err2str(rd_kafka_last_error()));
        return -1;
    }
    batch_reserve(b, (size_t)n > 0 ? (size_t)n : 1);
    long at = 0;
    for (ssize_t i = 0; i < n; i++) {
        rd_kafka_message_t *m = v2_messages[i];
        // A partition EOF or another event: not a record.
        if (!m->err) {
            if (do_verify) verify_record(m->partition, m->key, m->key_len, m->payload, m->len);
            b->timestamps[at++] = rd_kafka_message_timestamp(m, NULL);
        }
        rd_kafka_message_destroy(m);
    }
    return at;
}

static long v2_assignment(void) {
    rd_kafka_topic_partition_list_t *parts = NULL;
    if (rd_kafka_assignment(v2_rk, &parts) != RD_KAFKA_RESP_ERR_NO_ERROR) return 0;
    long n = parts ? parts->cnt : 0;
    if (parts) rd_kafka_topic_partition_list_destroy(parts);
    return n;
}

static bool v2_close(char *error, size_t size) {
    rd_kafka_queue_destroy(v2_queue);
    rd_kafka_resp_err_t err = rd_kafka_consumer_close(v2_rk);
    rd_kafka_destroy(v2_rk);
    free(v2_messages);
    v2_rk = NULL;
    if (err) {
        snprintf(error, size, "%s", rd_kafka_err2str(err));
        return false;
    }
    return true;
}

static const backend_t V2 = {
    .create = v2_create,
    .subscribe = v2_subscribe,
    .poll = v2_poll,
    .assignment = v2_assignment,
    .close = v2_close,
    .name = "C Kafka Consumer (v2, librdkafka)",
    .client = "librdkafka",
};
#endif

static const backend_t *backend = &V3;

// --------------------------------------------------------------------------
// Topic
// --------------------------------------------------------------------------

// Creates (or verifies) the topic with the C admin client. Best-effort: a
// failure here is non-fatal (the topic may already exist, or auto-create may
// be on); log and continue.
static void ensure_topic(const args_t *a) {
    printf(">>> Ensuring topic '%s' (%u partitions)...\n", a->topic, a->partitions);
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, (void *)"bootstrap.servers", (void *)a->bootstrap);
    perf_put_security(props, &security, NULL);
    // The client config authenticates topic creation as the consumer and the
    // load generator.
    for (int i = 0; i < client_config_count; i++) {
        kafka_Map_put(props, client_config_keys[i], client_config_values[i]);
    }
    kafka_admin_Admin_t *admin = perf_admin_new(props);
    kafka_Map_destroy(props);
    if (admin == NULL) {
        printf("    WARN: could not create the admin client (continuing)\n");
        return;
    }
    // Roll segments at 512 MB so retention can actually purge old data during a
    // long high-throughput run (bounds disk under --peak). The replication
    // factor is the broker default (a hardcoded RF=1 is rejected by Confluent
    // Cloud).
    char retention[32];
    snprintf(retention, sizeof retention, "%" PRId64, a->retention_ms);
    kafka_Map_t *configs = kafka_Map_new();
    kafka_Map_put(configs, (void *)"retention.ms", retention);
    kafka_Map_put(configs, (void *)"segment.bytes", (void *)"536870912");
    char message[512];
    switch (perf_admin_create_topic(admin, a->topic, (int32_t)a->partitions, configs, message, sizeof message)) {
    case PERF_TOPIC_DONE: printf("    topic ready\n"); break;
    case PERF_TOPIC_ALREADY: printf("    (topic already exists)\n"); break;
    case PERF_TOPIC_FAILED: printf("    WARN: could not create the topic: %s (continuing)\n", message); break;
    }
    kafka_Map_destroy(configs);
    perf_admin_close(admin);
}

// --------------------------------------------------------------------------
// Load
// --------------------------------------------------------------------------

// The load-only child: watches its stdin, a pipe whose write end only the
// parent holds, and exits at its end of file, which comes when the parent
// closes it or dies, however it dies.
static void *watch_parent(void *arg) {
    (void)arg;
    char c;
    for (;;) {
        ssize_t r = read(STDIN_FILENO, &c, 1);
        if (r == 0 || (r < 0 && errno != EINTR)) _exit(0);
    }
    return NULL;
}

// The --load-only child: produces --num-records records of --message-size
// bytes to --topic at --throughput records/s (--peak: unbounded), then keeps
// the producer, delivering what it queued, until the parent stops it. SIGTERM
// keeps its default action, so the parent's stop ends the child at once,
// dropping what is still queued, as killing the load generator did.
static int load_only(const args_t *a) {
#ifdef __linux__
    // The parent's death, in addition to the end of the pipe.
    prctl(PR_SET_PDEATHSIG, SIGTERM);
#endif
    pthread_t watcher;
    pthread_create(&watcher, NULL, watch_parent, NULL);
    pthread_detach(watcher);
    char error[1024];
    if (a->client_config && !load_client_config(a->client_config, error, sizeof error)) {
        fprintf(stderr, "load: %s\n", error);
        return 1;
    }
    if (!load_producer_create(a, error, sizeof error)) {
        fprintf(stderr, "load: failed to create the producer: %s\n", error);
        return 1;
    }
    uint8_t *value = malloc(a->message_size > 0 ? a->message_size : 1);
    if (value == NULL) abort();
    for (uint64_t i = 0; i < a->message_size; i++) value[i] = (uint8_t)rand();
    long start = perf_now_ns();
    // Checked every `step` records: often enough for a smooth rate, rarely
    // enough to cost nothing at a high one.
    uint64_t step = a->peak ? UINT64_MAX : (a->throughput / 1000 > 0 ? a->throughput / 1000 : 1);
    uint64_t errors = 0;
    for (uint64_t i = 0; i < a->num_records; i++) {
        if (!load_producer_send(a->topic, value, a->message_size, error, sizeof error)) {
            if (errors++ == 0) fprintf(stderr, "load: send failed: %s\n", error);
        }
        if (!a->peak && a->throughput > 0 && (i + 1) % step == 0) {
            long due = start + (long)((double)(i + 1) / (double)a->throughput * 1e9);
            long now = perf_now_ns();
            if (due > now) {
                struct timespec pause = {(due - now) / 1000000000L, (due - now) % 1000000000L};
                nanosleep(&pause, NULL);
            }
        }
    }
    if (errors > 1) fprintf(stderr, "load: %" PRIu64 " sends failed\n", errors);
    // The records sent are delivered while the parent measures; the parent
    // ends this process.
    for (;;) pause();
}

// The load child, as the parent sees it.
typedef struct {
    pid_t pid;
    // The write end of the child's stdin.
    int pipe_fd;
    bool running;
} load_t;

// This binary, as main() was started, to run again as the load child.
static const char *self_path = NULL;

// Starts the load child with enough records to cover warmup + the full
// measurement window plus slack, so the stream never dries up mid-measurement.
static bool start_load(load_t *load, const args_t *a, char *error, size_t size) {
    uint64_t total_records =
        a->has_num_records ? a->num_records : a->throughput * (a->duration_s + 30) + a->warmup_messages;
    // `-1` = unbounded peak (kafka-producer-perf-test's convention).
    char throughput[32], message_size[32], num_records[32];
    snprintf(throughput, sizeof throughput, "%" PRIu64, a->throughput);
    snprintf(message_size, sizeof message_size, "%" PRIu64, a->message_size);
    snprintf(num_records, sizeof num_records, "%" PRIu64, total_records);
    printf(">>> Launching producer: throughput=%s (%s), %" PRIu64 " bytes, ~%" PRIu64 " records, compression=%s\n",
           a->peak ? "-1" : throughput, a->peak ? "PEAK/unbounded" : "fixed msg/s", a->message_size, total_records,
           a->compression_type ? a->compression_type : "default");
    char *argv[20];
    int n = 0;
    argv[n++] = (char *)self_path;
    argv[n++] = "--load-only";
    argv[n++] = "--bootstrap";
    argv[n++] = (char *)a->bootstrap;
    argv[n++] = "--topic";
    argv[n++] = (char *)a->topic;
    argv[n++] = "--throughput";
    argv[n++] = throughput;
    argv[n++] = "--message-size";
    argv[n++] = message_size;
    argv[n++] = "--num-records";
    argv[n++] = num_records;
    if (a->peak) argv[n++] = "--peak";
    if (a->compression_type) {
        argv[n++] = "--compression-type";
        argv[n++] = (char *)a->compression_type;
    }
    if (a->client_config) {
        argv[n++] = "--client-config";
        argv[n++] = (char *)a->client_config;
    }
    argv[n] = NULL;

    // The child's stdin: a pipe whose write end stays in this process only
    // (close-on-exec), so its end of file tells the child this process ended.
    int fds[2];
    if (pipe(fds) != 0) {
        snprintf(error, size, "pipe: %s", strerror(errno));
        return false;
    }
    fcntl(fds[0], F_SETFD, FD_CLOEXEC);
    fcntl(fds[1], F_SETFD, FD_CLOEXEC);
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    // dup2 clears close-on-exec on the child's stdin.
    posix_spawn_file_actions_adddup2(&actions, fds[0], STDIN_FILENO);
    int rc = strchr(self_path, '/') != NULL ? posix_spawn(&load->pid, self_path, &actions, NULL, argv, environ)
                                            : posix_spawnp(&load->pid, self_path, &actions, NULL, argv, environ);
    posix_spawn_file_actions_destroy(&actions);
    close(fds[0]);
    if (rc != 0) {
        close(fds[1]);
        snprintf(error, size, "posix_spawn %s: %s", self_path, strerror(rc));
        return false;
    }
    load->pipe_fd = fds[1];
    load->running = true;
    return true;
}

// Whether the load child has exited on its own, which it does only on a
// failure; `error` then says how.
static bool load_exited(load_t *load, char *error, size_t size) {
    if (!load->running) return false;
    int status;
    if (waitpid(load->pid, &status, WNOHANG) != load->pid) return false;
    load->running = false;
    close(load->pipe_fd);
    if (WIFEXITED(status)) {
        snprintf(error, size, "the load process exited with status %d", WEXITSTATUS(status));
    } else {
        snprintf(error, size, "the load process was killed by signal %d", WTERMSIG(status));
    }
    return true;
}

// Stops the load child: SIGTERM, then SIGKILL if it has not exited within 5 s,
// and reaps it.
static void stop_load(load_t *load) {
    if (!load->running) return;
    load->running = false;
    kill(load->pid, SIGTERM);
    close(load->pipe_fd);
    long deadline = perf_now_ns() + 5000000000L;
    for (;;) {
        pid_t r = waitpid(load->pid, NULL, WNOHANG);
        if (r == load->pid || (r < 0 && errno != EINTR)) return;
        if (perf_now_ns() >= deadline) break;
        struct timespec pause = {0, 10 * 1000 * 1000};
        nanosleep(&pause, NULL);
    }
    kill(load->pid, SIGKILL);
    while (waitpid(load->pid, NULL, 0) < 0 && errno == EINTR) {
    }
}

// --------------------------------------------------------------------------
// Output
// --------------------------------------------------------------------------

static void emit_interval(FILE *jsonl, uint64_t idx, double elapsed_total_s, double interval_s, uint64_t msgs,
                          double throughput, const perf_Histogram *h, double cpu, double rss_mb) {
    double avg = perf_histogram_avg(h);
    long p50 = perf_histogram_percentile(h, 50.0);
    long p99 = perf_histogram_percentile(h, 99.0);
    long p999 = perf_histogram_percentile(h, 99.9);
    long max = perf_histogram_max(h);
    printf("[interval %" PRIu64 "] t=%6.1fs msgs=%7" PRIu64 " thr=%9.0f msg/s  avg=%6.2f p50=%ld p99=%ld p999=%ld "
           "max=%ld ms  cpu=%5.1f%% rss=%6.1fMB\n",
           idx, elapsed_total_s, msgs, throughput, avg, p50, p99, p999, max, cpu, rss_mb);
    fprintf(jsonl,
            "{\"type\":\"interval\",\"idx\":%" PRIu64 ",\"elapsed_s\":%.2f,\"interval_s\":%.2f,\"msgs\":%" PRIu64
            ",\"throughput_msg_s\":%.2f,\"lat_avg_ms\":%.2f,\"lat_p50_ms\":%ld,\"lat_p99_ms\":%ld,\"lat_p999_ms\":%ld,"
            "\"lat_max_ms\":%ld,\"cpu_pct\":%.1f,\"rss_mb\":%.1f}\n",
            idx, elapsed_total_s, interval_s, msgs, throughput, avg, p50, p99, p999, max, cpu, rss_mb);
    fflush(jsonl);
}

typedef struct {
    double cpu_avg, cpu_min, cpu_max, rss_avg, rss_min, rss_max;
} resources_t;

static bool write_summary(FILE *jsonl, const char *run_dir, const args_t *a, const perf_Histogram *h,
                          double total_bytes, double duration_s, const perf_Histogram *rpp, const resources_t *r) {
    uint64_t measured = h->count;
    double throughput_msg_s = duration_s > 0.0 ? (double)measured / duration_s : 0.0;
    double throughput_mb_s = duration_s > 0.0 ? (total_bytes / (1024.0 * 1024.0)) / duration_s : 0.0;
    long min = perf_histogram_min(h), max = perf_histogram_max(h);
    double avg = perf_histogram_avg(h);
    double stddev = perf_histogram_stddev(h);
    long p50 = perf_histogram_percentile(h, 50.0);
    long p90 = perf_histogram_percentile(h, 90.0);
    long p95 = perf_histogram_percentile(h, 95.0);
    long p99 = perf_histogram_percentile(h, 99.0);
    long p999 = perf_histogram_percentile(h, 99.9);
    const char *rule = "======================================================================";

    printf("\n%s\n", rule);
    printf("SUMMARY — %s (warmup %" PRIu64 " excluded)\n", backend->name, a->warmup_messages);
    printf("%s\n", rule);
    printf("Measured messages: %" PRIu64 "\n", measured);
    printf("Duration:          %.2f s\n", duration_s);
    printf("Throughput:        %.0f msg/s  (%.2f MiB/s)\n", throughput_msg_s, throughput_mb_s);
    printf("E2E latency (ms):  min=%ld avg=%.2f stddev=%.2f p50=%ld p90=%ld p95=%ld p99=%ld p99.9=%ld max=%ld\n", min,
           avg, stddev, p50, p90, p95, p99, p999, max);
    printf("CPU (%% one core):  avg=%.1f min=%.1f max=%.1f\n", r->cpu_avg, r->cpu_min, r->cpu_max);
    printf("RSS (MB, current): avg=%.1f min=%.1f max=%.1f\n", r->rss_avg, r->rss_min, r->rss_max);
    // Every record polled, the warmup's included.
    if (do_verify) {
        printf("Verified records:  %" PRIu64 " polled  (bits set: %" PRIu64 ", failed: %" PRIu64 ")\n", verify_records,
               verify_ones, verify_failed);
    }
    printf("%s\n", rule);

    fprintf(jsonl,
            "{\"type\":\"summary\",\"client\":\"%s\",\"messages\":%" PRIu64 ",\"duration_s\":%.2f,"
            "\"throughput_msg_s\":%.2f,\"throughput_mib_s\":%.2f,"
            "\"lat_min_ms\":%ld,\"lat_avg_ms\":%.2f,\"lat_stddev_ms\":%.2f,\"lat_p50_ms\":%ld,\"lat_p90_ms\":%ld,"
            "\"lat_p95_ms\":%ld,\"lat_p99_ms\":%ld,\"lat_p999_ms\":%ld,\"lat_max_ms\":%ld,"
            "\"cpu_avg_pct\":%.1f,\"cpu_min_pct\":%.1f,\"cpu_max_pct\":%.1f,"
            "\"rss_avg_mb\":%.1f,\"rss_min_mb\":%.1f,\"rss_max_mb\":%.1f,"
            "\"rpp_n\":%" PRIu64 ",\"rpp_min\":%ld,\"rpp_mean\":%.2f,\"rpp_p50\":%ld,\"rpp_p99\":%ld,\"rpp_max\":%ld}\n",
            backend->client, measured, duration_s, throughput_msg_s, throughput_mb_s, min, avg, stddev, p50, p90, p95,
            p99, p999, max, r->cpu_avg, r->cpu_min, r->cpu_max, r->rss_avg, r->rss_min, r->rss_max, rpp->count,
            perf_histogram_min(rpp), perf_histogram_avg(rpp), perf_histogram_percentile(rpp, 50.0),
            perf_histogram_percentile(rpp, 99.0), perf_histogram_max(rpp));
    if (fflush(jsonl) != 0) return false;

    // The same summary in the shape (keys, units, `latency_ms`) of the
    // producer harnesses' results.json, which `cargo xtask perf-cloud` reads.
    // Not written when nothing was measured: zeros would read as a result.
    if (a->results_file != NULL && measured > 0) {
        char client[64];
        snprintf(client, sizeof client, "%s-consumer", backend->client);
        perf_Results results = {
            .test = "consumer",
            .client = client,
            .topic = a->topic,
            .messages_measured = (long)measured,
            .duration_s = duration_s,
            .throughput_msg_s = throughput_msg_s,
            .throughput_mib_s = throughput_mb_s,
            .latency_min = (double)min,
            .latency_avg = avg,
            .latency_max = (double)max,
            .integral_min_max = true,
            .p50 = p50,
            .p90 = p90,
            .p95 = p95,
            .p99 = p99,
            .p999 = p999,
            .cpu_avg_pct = r->cpu_avg,
            .rss_avg_kib = r->rss_avg * 1024.0,
            .buffer_memory_allocation_strategy = NULL,
        };
        if (!perf_write_results(a->results_file, &results)) return false;
    }

    // Human-readable summary alongside the JSONL.
    // Room for the longest run_dir plus the file name.
    char path[4200];
    snprintf(path, sizeof path, "%s/summary.md", run_dir);
    FILE *md = fopen(path, "w");
    if (md == NULL) return false;
    fprintf(md, "# Consumer E2E Latency — C (%s)\n\n", backend->client);
    fprintf(md, "| metric | value |\n|---|---|\n");
    fprintf(md, "| measured messages | %" PRIu64 " |\n", measured);
    fprintf(md, "| duration (s) | %.2f |\n", duration_s);
    fprintf(md, "| throughput (msg/s) | %.0f |\n", throughput_msg_s);
    fprintf(md, "| throughput (MiB/s) | %.2f |\n", throughput_mb_s);
    fprintf(md, "| latency min (ms) | %ld |\n", min);
    fprintf(md, "| latency avg (ms) | %.2f |\n", avg);
    fprintf(md, "| latency p50 (ms) | %ld |\n", p50);
    fprintf(md, "| latency p90 (ms) | %ld |\n", p90);
    fprintf(md, "| latency p95 (ms) | %ld |\n", p95);
    fprintf(md, "| latency p99 (ms) | %ld |\n", p99);
    fprintf(md, "| latency p99.9 (ms) | %ld |\n", p999);
    fprintf(md, "| latency max (ms) | %ld |\n", max);
    return fclose(md) == 0;
}

static bool write_config(const char *run_dir, const args_t *a) {
    // Room for the longest run_dir plus the file name.
    char path[4200];
    snprintf(path, sizeof path, "%s/config.json", run_dir);
    FILE *f = fopen(path, "w");
    if (f == NULL) return false;
    char compression[64];
    if (a->compression_type)
        snprintf(compression, sizeof compression, "\"%s\"", a->compression_type);
    else
        snprintf(compression, sizeof compression, "null");
    fprintf(f,
            "{\"bootstrap\":\"%s\",\"topic\":\"%s\",\"group_id\":\"%s\",\"throughput_msg_s\":%" PRIu64
            ",\"duration_s\":%" PRIu64 ",\"message_size\":%" PRIu64 ",\"partitions\":%u,\"warmup_messages\":%" PRIu64
            ",\"interval_s\":%" PRIu64 ",\"poll_timeout_ms\":%" PRIu64 ",\"produce\":%s,\"compression_type\":%s}\n",
            a->bootstrap, a->topic, a->group_id, a->throughput, a->duration_s, a->message_size, a->partitions,
            a->warmup_messages, a->interval_s, a->poll_timeout_ms, a->produce ? "true" : "false", compression);
    return fclose(f) == 0;
}

// `mkdir -p`.
static bool make_dirs(const char *path) {
    char buf[4096];
    snprintf(buf, sizeof buf, "%s", path);
    for (char *p = buf + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(buf, 0777) != 0 && errno != EEXIST) return false;
            *p = '/';
        }
    }
    return mkdir(buf, 0777) == 0 || errno == EEXIST;
}

// --------------------------------------------------------------------------
// Run
// --------------------------------------------------------------------------

// Diagnostic: verify the CPU/RSS sampler against a known CPU-burning workload.
static void selftest_cpu(void) {
    printf("ResourceSampler self-test (burning CPU on this thread)...\n");
    perf_ProcSampler sampler;
    perf_proc_sampler_init(&sampler);
    volatile uint64_t x = 0;
    for (int i = 0; i < 5; i++) {
        long spin_until = perf_now_ns() + 800L * 1000000L;
        while (perf_now_ns() < spin_until) {
            for (int j = 0; j < 200000; j++) x = x * 6364136223846793005ULL + 1;
        }
        double cpu;
        long rss;
        perf_proc_sampler_sample(&sampler, &cpu, &rss);
        printf("  sample %d: cpu=%.1f%% rss=%.1fMB  (sink=%" PRIu64 ")\n", i, cpu, (double)rss / (1024.0 * 1024.0),
               (uint64_t)(x & 0xff));
    }
}

static char failure[1024];

static int fail(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(failure, sizeof failure, fmt, ap);
    va_end(ap);
    return 1;
}

static int run(const args_t *a) {
    const char *rule = "======================================================================";
    printf("%s\n", rule);
    printf("Consumer E2E Latency Benchmark — %s\n", backend->name);
    printf("%s\n", rule);
    printf("Bootstrap:   %s%s\n", a->bootstrap, a->smoke ? " (smoke run, compose broker)" : "");
    printf("Topic:       %s\n", a->topic);
    printf("Group:       %s\n", a->group_id);
    printf("Throughput:  %" PRIu64 " msg/s\n", a->throughput);
    printf("Duration:    %" PRIu64 " s (after warmup)\n", a->duration_s);
    printf("Msg size:    %" PRIu64 " bytes\n", a->message_size);
    printf("Warmup:      %" PRIu64 " messages\n", a->warmup_messages);
    printf("Interval:    %" PRIu64 " s\n", a->interval_s);
    printf("%s\n", rule);

    char error[1024];
    if (a->client_config && !load_client_config(a->client_config, error, sizeof error)) {
        return fail("%s", error);
    }
    if (a->create_topic) {
        ensure_topic(a);
    }

    printf("Offset reset: %s\n", a->offset_reset);
    printf("Verify:       %s\n", do_verify ? "on (DO_VERIFY=True)" : "off");
    if (a->client_config) {
        printf("Client config: loaded %s (SASL/SSL etc.)\n", a->client_config);
    }
    printf("Fetch config: fetch.min.bytes=%s fetch.max.wait.ms=%s max.partition.fetch.bytes=%s fetch.max.bytes=%s "
           "max.poll.records=%s\n",
           a->fetch_min_bytes ? a->fetch_min_bytes : "default", a->fetch_max_wait_ms ? a->fetch_max_wait_ms : "default",
           a->max_partition_fetch_bytes ? a->max_partition_fetch_bytes : "default",
           a->fetch_max_bytes ? a->fetch_max_bytes : "default", a->max_poll_records ? a->max_poll_records : "default");

    // The histograms are allocated once, here, before the client has allocated
    // and freed anything large, so they are fresh zero pages, resident only
    // where written.
    perf_Histogram overall, interval_hist, rpp;
    perf_histogram_init(&overall, PERF_HISTOGRAM_MAX_MS);
    perf_histogram_init(&interval_hist, PERF_HISTOGRAM_MAX_MS);
    // Records-per-poll distribution over NON-EMPTY polls during the
    // measurement window only.
    perf_histogram_init(&rpp, PERF_RPP_MAX);
    batch_t batch = {NULL, 0};
    load_t load = {0};
    FILE *jsonl = NULL;
    int status = 0;
    bool consumer_created = false;

    if (!backend->create(a, error, sizeof error)) {
        status = fail("%s", error);
        goto done;
    }
    consumer_created = true;
    if (!backend->subscribe(a->topic, error, sizeof error)) {
        status = fail("%s", error);
        goto done;
    }
    printf("\n>>> Subscribed; waiting for partition assignment (KIP-848 join)...\n");

    // Wait for assignment before starting the producer, so the very first
    // produced records are not unfairly counted against join latency.
    long join_start = perf_now_ns();
    long last_join_log = join_start;
    for (;;) {
        // Poll drives the join handshake.
        long n = backend->poll(a->poll_timeout_ms, &batch, error, sizeof error);
        if (n < 0) {
            status = fail("%s", error);
            goto done;
        }
        long assigned = backend->assignment();
        double elapsed = (double)(perf_now_ns() - join_start) / 1e9;
        if (assigned > 0) {
            printf("    assigned %ld partition(s) after %.1fs\n", assigned, elapsed);
            break;
        }
        // Heartbeat so a slow join is visible rather than looking hung.
        if (perf_now_ns() - last_join_log >= 5000000000L) {
            printf("    [join] %.0fs elapsed, assignment=0, last poll returned %ld records\n", elapsed, n);
            last_join_log = perf_now_ns();
        }
        if (elapsed >= (double)a->join_timeout_s) {
            status = fail("timed out (%" PRIu64 "s) waiting for partition assignment — the KIP-848 join did not "
                          "complete; raise --join-timeout or investigate the client join path",
                          a->join_timeout_s);
            goto done;
        }
    }

    // Settle to the live edge BEFORE starting the producer: poll (discarding
    // any records) until two polls in a row are empty, so every measured
    // record was produced after the consumer was already polling.
    if (a->produce) {
        printf(">>> Settling to the live edge (polling until empty) before starting producer...\n");
        long settle_deadline = perf_now_ns() + 15000000000L;
        int empties = 0;
        for (;;) {
            long n = backend->poll(a->poll_timeout_ms, &batch, error, sizeof error);
            if (n < 0) {
                status = fail("%s", error);
                goto done;
            }
            if (n == 0) {
                if (++empties >= 2) break;
            } else {
                empties = 0;
            }
            if (perf_now_ns() >= settle_deadline) {
                printf("    (settle timeout — proceeding; positions should be at latest)\n");
                break;
            }
        }
        printf("    at live edge; starting producer now.\n");
        if (!start_load(&load, a, error, sizeof error)) {
            status = fail("failed to launch producer (%s)", error);
            goto done;
        }
    } else {
        printf(">>> --no-produce: drive the producer externally now.\n");
    }

    perf_ProcSampler sampler;
    perf_proc_sampler_init(&sampler);
    double rss_sum = 0.0, rss_min = 1e300, rss_max = 0.0;
    double cpu_sum = 0.0, cpu_min = 1e300, cpu_max = 0.0;
    uint64_t rss_samples = 0;

    uint64_t messages_consumed = 0;
    // With no warmup the measurement starts with the first poll.
    bool warmup_complete = a->warmup_messages == 0;
    long measure_start = perf_now_ns();
    long interval_start = perf_now_ns();
    uint64_t interval_count = 0;
    long duration_ns = (long)a->duration_s * 1000000000L;
    long interval_ns = (long)a->interval_s * 1000000000L;

    char run_dir[4096];
    snprintf(run_dir, sizeof run_dir, "%s/%s", a->results_dir, a->group_id);
    char path[4200];
    snprintf(path, sizeof path, "%s/metrics.jsonl", run_dir);
    if (!make_dirs(run_dir) || (jsonl = fopen(path, "w")) == NULL || !write_config(run_dir, a)) {
        status = fail("failed to write %s: %s", run_dir, strerror(errno));
        goto done;
    }

    printf("\n>>> Measuring (warmup %" PRIu64 " msgs, then %" PRIu64 " s)...\n\n", a->warmup_messages, a->duration_s);

    // Safety bound so a dead producer can't hang the run forever.
    long loop_start = perf_now_ns();
    long no_data_deadline = loop_start + 120000000000L;
    bool first_record_seen = false;
    uint64_t polls = 0;
    // Wall time inside poll() vs. inside the harness's per-record processing.
    double poll_nanos = 0.0, proc_nanos = 0.0;

    for (;;) {
        long p0 = perf_now_ns();
        long n = backend->poll(a->poll_timeout_ms, &batch, error, sizeof error);
        poll_nanos += (double)(perf_now_ns() - p0);
        polls++;
        if (n < 0) {
            status = fail("%s", error);
            goto done;
        }
        if (a->verbose) {
            printf("    [poll %" PRIu64 "] %ld records\n", polls, n);
        }

        if (n == 0) {
            if (load_exited(&load, error, sizeof error)) {
                status = fail("%s", error);
                goto done;
            }
            if (perf_now_ns() >= no_data_deadline && messages_consumed == 0) {
                status = fail("no records received within 120s (producer not running?)");
                goto done;
            }
            if (warmup_complete && perf_now_ns() - measure_start >= duration_ns) break;
            continue;
        }
        if (!first_record_seen) {
            first_record_seen = true;
            printf(">>> first records arrived %.1fs after producer start (after %" PRIu64 " polls)\n",
                   (double)(perf_now_ns() - loop_start) / 1e9, polls);
        }

        // Tight per-record loop: count, skip warmup, record e2e latency.
        if (warmup_complete) {
            perf_histogram_record(&rpp, n);
        }
        long q0 = perf_now_ns();
        int64_t poll_now = perf_now_ms();
        for (long i = 0; i < n; i++) {
            messages_consumed++;
            if (messages_consumed <= a->warmup_messages) {
                if (messages_consumed == a->warmup_messages) {
                    warmup_complete = true;
                    measure_start = perf_now_ns();
                    interval_start = measure_start;
                    // The sampler's baseline dates from before warmup; restart
                    // it so the summary's CPU average excludes warmup CPU time.
                    perf_proc_sampler_init(&sampler);
                    printf("    warmup complete (%" PRIu64 " msgs); measuring now\n", a->warmup_messages);
                }
                continue;
            }
            int64_t ts = batch.timestamps[i];
            if (ts > 0) {
                long latency = (long)(poll_now - ts);
                perf_histogram_record(&overall, latency);
                perf_histogram_record(&interval_hist, latency);
            }
        }
        proc_nanos += (double)(perf_now_ns() - q0);

        // Interval reporting (only after warmup).
        if (warmup_complete && perf_now_ns() - interval_start >= interval_ns) {
            double elapsed_s = (double)(perf_now_ns() - interval_start) / 1e9;
            double cpu;
            long rss;
            perf_proc_sampler_sample(&sampler, &cpu, &rss);
            double rss_mb = (double)rss / (1024.0 * 1024.0);
            rss_sum += rss_mb;
            if (rss_mb < rss_min) rss_min = rss_mb;
            if (rss_mb > rss_max) rss_max = rss_mb;
            rss_samples++;
            cpu_sum += cpu;
            if (cpu < cpu_min) cpu_min = cpu;
            if (cpu > cpu_max) cpu_max = cpu;
            uint64_t icount = interval_hist.count;
            emit_interval(jsonl, interval_count, (double)(perf_now_ns() - measure_start) / 1e9, elapsed_s, icount,
                          (double)icount / elapsed_s, &interval_hist, cpu, rss_mb);
            perf_histogram_reset(&interval_hist);
            interval_start = perf_now_ns();
            interval_count++;
        }

        if (warmup_complete && perf_now_ns() - measure_start >= duration_ns) break;
    }

    double measured_duration_s = (double)(perf_now_ns() - measure_start) / 1e9;

    // Stop the producer (it may still be producing its slack records).
    stop_load(&load);

    // Bytes derived from the fixed producer record size, so the per-record
    // loop never reads the key or value.
    double total_bytes = (double)overall.count * (double)a->message_size;
    double busy = poll_nanos + proc_nanos > 1.0 ? poll_nanos + proc_nanos : 1.0;
    printf("\nLoop breakdown over %" PRIu64 " polls: poll()=%.1f%%  per-record processing=%.1f%%  "
           "(avg %.0f records/poll)\n",
           polls, 100.0 * poll_nanos / busy, 100.0 * proc_nanos / busy,
           (double)overall.count / (double)(polls > 0 ? polls : 1));
    printf("Records/poll distribution (non-empty polls, post-warmup): n=%" PRIu64 " min=%ld mean=%.1f p50=%ld p99=%ld "
           "max=%ld\n",
           rpp.count, perf_histogram_min(&rpp), perf_histogram_avg(&rpp), perf_histogram_percentile(&rpp, 50.0),
           perf_histogram_percentile(&rpp, 99.0), perf_histogram_max(&rpp));

    resources_t resources = {
        .cpu_avg = rss_samples > 0 ? cpu_sum / (double)rss_samples : 0.0,
        .cpu_min = rss_samples > 0 ? cpu_min : 0.0,
        .cpu_max = cpu_max,
        .rss_avg = rss_samples > 0 ? rss_sum / (double)rss_samples : 0.0,
        .rss_min = rss_samples > 0 ? rss_min : 0.0,
        .rss_max = rss_max,
    };
    if (!write_summary(jsonl, run_dir, a, &overall, total_bytes, measured_duration_s, &rpp, &resources)) {
        status = fail("failed to write the summary under %s: %s", run_dir, strerror(errno));
        goto done;
    }
    printf("\nResults written to: %s\n", run_dir);

    if (do_verify && verify_failed > 0) {
        status = fail("%" PRIu64 " polled records had a negative partition", verify_failed);
    } else if (overall.count == 0) {
        status = fail("no records measured");
    } else if (a->p99_limit_ms > 0 && (uint64_t)perf_histogram_percentile(&overall, 99.0) > a->p99_limit_ms) {
        status = fail("p99 latency %ld ms exceeds %" PRIu64 " ms budget", perf_histogram_percentile(&overall, 99.0),
                      a->p99_limit_ms);
    }

done:
    stop_load(&load);
    if (jsonl != NULL) fclose(jsonl);
    // Closed only once the results are on disk: a close error (e.g. a KIP-848
    // leave-group timeout) says nothing about the measurement, so it is a
    // warning and neither discards the results nor changes the exit status.
    if (consumer_created && !backend->close(error, sizeof error)) {
        fprintf(stderr, "warning: closing the consumer failed: %s\n", error);
    }
    free(batch.timestamps);
    perf_histogram_free(&overall);
    perf_histogram_free(&interval_hist);
    perf_histogram_free(&rpp);
    return status;
}

int main(int argc, char **argv) {
    // Line-buffered even when piped, as Rust's stdout is.
    setvbuf(stdout, NULL, _IOLBF, 0);
    srand((unsigned)time(NULL));
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--selftest-cpu") == 0) {
            selftest_cpu();
            return 0;
        }
    }
    args_t args;
    parse_args(argc, argv, &args);
    perf_security_from_env(&security);
    if (args.load_only) {
        return load_only(&args);
    }
    self_path = argv[0];

    const char *verify = perf_env_opt("DO_VERIFY");
    do_verify = verify == NULL || strcmp(verify, "True") == 0;

    const char *client_version = perf_env_opt("CLIENT_VERSION");
    if (client_version != NULL && strcmp(client_version, "2") == 0) {
        CLIENT_VERSION = 2;
    }
    if (CLIENT_VERSION == 2) {
#ifdef HAVE_RDKAFKA
        backend = &V2;
#else
        fprintf(stderr, "CLIENT_VERSION=2 needs the librdkafka backend, which this build left out: "
                        "librdkafka was not found when it was configured (pkg-config rdkafka)\n");
        return 2;
#endif
    }

    int status = run(&args);
    for (int i = 0; i < client_config_count; i++) {
        free(client_config_keys[i]);
        free(client_config_values[i]);
    }
    if (status != 0) {
        fprintf(stderr, "benchmark failed: %s\n", failure);
    }
    return status;
}
