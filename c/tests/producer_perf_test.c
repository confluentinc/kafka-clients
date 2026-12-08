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

// Producer performance test for the C bindings.
//
//   * CLIENT_VERSION=3 -> Rust client C bindings (default; client under test)
//   * CLIENT_VERSION=2 -> librdkafka (reference baseline), compiled in only when
//     CMake finds librdkafka (HAVE_RDKAFKA); without it CLIENT_VERSION=2 fails
//
// It mirrors the configuration contract, message shape, and metrics-file
// schema (metrics.jsonl) of the Rust producer performance test
// (rust/tests/performance/producer_perf_test.rs) so results are comparable
// across implementations. Configure via the same environment variables, with
// the same defaults, an empty value counting as unset: BOOTSTRAP_SERVERS,
// TOPIC_NAME, NUM_MESSAGES, LIMIT_RPS, KEY_SIZE, VALUE_SIZE, BATCH_SIZE,
// MAX_REQUEST_SIZE, BUFFER_MEMORY, BUFFER_MEMORY_ALLOCATION_STRATEGY, LINGER_MS,
// MAX_IN_FLIGHT, COMPRESSION_TYPE, ENABLE_IDEMPOTENCE, ACKS, USE_DEFAULTS,
// WARMUP_SECONDS, TEST_DURATION_SECONDS, DO_VERIFY, P99_LIMIT_MS,
// SECURITY_PROTOCOL, SASL_MECHANISM, SASL_USERNAME, SASL_PASSWORD, METRICS_FILE
// and RESULTS_FILE. Unset, ACKS and MAX_IN_FLIGHT are the client's defaults.
// The C-only ones: CLIENT_VERSION, CREATE_TOPIC, PARTITIONS, SSL_CA_LOCATION,
// MSG_F_BLOCK, PERF_DEBUG_TIMING and the librdkafka A/B knobs (PARTITIONER,
// STICKY_LINGER_MS, PERF_LRK_STATS).
//
// Two modes, as the Rust test has:
//   * BOOTSTRAP_SERVERS set: the benchmark, against that broker, with the full
//     defaults (600 s, unlimited rate, 120 s warmup). With CREATE_TOPIC (the
//     default) it deletes and re-creates TOPIC_NAME first.
//   * BOOTSTRAP_SERVERS unset: the latency smoke run against the compose broker
//     of c/tests/performance/docker-compose.yml (127.0.0.1:PERF_KAFKA_PORT,
//     19092 by default), with TEST_DURATION_SECONDS=10, LIMIT_RPS=100,
//     P99_LIMIT_MS=70 and WARMUP_SECONDS=0 unless set, on a topic of its own,
//     TOPIC_NAME plus the time.
//
// P99_LIMIT_MS (ms) asserts a per-message p99 latency budget when > 0 (0 =
// off); a breach makes the test exit non-zero. A counted run (LIMIT_RPS /
// NUM_MESSAGES) also stops after TEST_DURATION_SECONDS + 10 s of measured time,
// printing a `capped:` line (not a failure). Persistent synchronous send
// rejections fail the run (see send_rejections). A numeric variable that is
// not a whole number in its range, or a property the client rejects, fails the
// run before it produces. Opt-in (not run under ctest).

#include <confluent_kafka.h>
#ifdef HAVE_RDKAFKA
#include <librdkafka/rdkafka.h>
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>
#include <inttypes.h>
#include <limits.h>
#include <errno.h>
#include <sys/time.h>
#include <pthread.h>
#include <unistd.h>
#include <stdbool.h>
#include <stdatomic.h>
#include <math.h>

#include "perf_common.h"

#define GENERATED_MESSAGE_COUNT 10000
#define RANDOMNESS 0.5f
#define DEFAULT_KEY_SIZE 0
#define DEFAULT_VALUE_SIZE 2048

static long KEY_SIZE = DEFAULT_KEY_SIZE;
static long VALUE_SIZE = DEFAULT_VALUE_SIZE;
static long MESSAGE_SIZE = DEFAULT_KEY_SIZE + DEFAULT_VALUE_SIZE;
static int RANDOM_KEY = (int)(DEFAULT_KEY_SIZE * RANDOMNESS);
static int RANDOM_VALUE = (int)(DEFAULT_VALUE_SIZE * RANDOMNESS);
static long NUM_MESSAGES = 0;
static long LIMIT_RPS = 0;
static long TOTAL_SIZE;
static double TOTAL_SIZE_MB;
static const char* TOPIC = "test-topic";
static bool DO_VERIFY = true;
static int CLIENT_VERSION = 3;
static int WARMUP_S = 120;
static int TEST_DURATION_S = 600;
// When true (default), delete + re-create TOPIC before producing. PARTITIONS<0
// (and RF always) use the broker default, so this works on Confluent Cloud
// where RF=1 is rejected.
static bool CREATE_TOPIC = true;
static int PARTITIONS = -1;
// Unset: the smoke run against the compose broker (see the file header).
static const char *BOOTSTRAP_SERVERS = NULL;
static bool SMOKE = false;
static char smoke_bootstrap[64];
static char smoke_topic[256];
// SECURITY_PROTOCOL, SASL_MECHANISM, SASL_USERNAME and SASL_PASSWORD.
static perf_Security security;
#define SECURITY_PROTOCOL (security.security_protocol)
#define SASL_MECHANISM (security.sasl_mechanism)
#define SASL_USERNAME (security.sasl_username)
#define SASL_PASSWORD (security.sasl_password)
static const char *SSL_CA_LOCATION = NULL;
static const char *ENABLE_IDEMPOTENCE = "false";
// acks: all, -1, 1 or 0; NULL (unset) for the client default (all).
static const char *ACKS = NULL;
static int BATCH_SIZE_KB = 1024;
static int MAX_REQUEST_SIZE_KB = -1;
// NULL (unset) for the client default.
static const char *MAX_IN_FLIGHT = NULL;
static int BUFFER_MEMORY_MB = -1;
// `buffer.memory.allocation.strategy` (v3): full or incremental; NULL (unset)
// for incremental with no compression and a batch of at least 16 KiB, else
// full, as the Rust test chooses.
static const char *BUFFER_MEMORY_ALLOCATION_STRATEGY = NULL;
// librdkafka's largest queue.buffering.max.kbytes, in MiB.
#define MAX_BUFFER_MEMORY_MB (INT_MAX / 1024)
static int PERF_DEBUG_TIMING = 0;
#ifdef HAVE_RDKAFKA
// v2 producev flags: 0 (retried on QUEUE_FULL), or RD_KAFKA_MSG_F_BLOCK when
// MSG_F_BLOCK is true / 1. Read once in main.
static int V2_MSG_FLAGS = 0;
#endif
static const char *COMPRESSION_TYPE = "none";
static const char *LINGER_MS = "5";
// When true, omit every performance-tuning knob and let the client run at its
// own defaults (only bootstrap servers, client id and SASL are configured).
// Mirrors the Python and Rust producer performance tests' USE_DEFAULTS.
static bool USE_DEFAULTS = false;
static int64_t buffer_memory_bytes;
int64_t batch_size_bytes;
int64_t max_request_size_bytes;

static long after_ns = 0;
// Exact per-record latency statistics (CLOCK_MONOTONIC ns) over the records
// that recorded a latency; avg/min/max come from these, never from the
// histogram buckets, which only feed the percentiles.
static long total_latency = 0;
static long max_latency = 0;
static long min_latency = LONG_MAX;
static long latency_samples = 0;
static long completed_messages = 0;
static long first_message_time = 0;
static long verified = 0;
// Per-message p99 latency budget (ms). 0 disables the assertion.
static long P99_LIMIT_MS = 0;
// Machine-readable summary file, matching the other producer perf tests.
static const char *RESULTS_FILE = "results.json";
static const char *METRICS_FILE = "metrics.jsonl";
static bool latency_budget_exceeded = false;
// Set when results.json could not be written; fails the run.
static bool results_write_failed = false;
// Set when the run cannot produce a trustworthy result: an early exit before
// the summary (producer creation or warmup failure) or an inconsistent summary
// (verified != completed, or completed != NUM_MESSAGES unless the duration cap
// interrupted the run). Fails the run.
static bool run_failed = false;
// Counted runs (NUM_MESSAGES > 0) stop at NUM_MESSAGES or after
// TEST_DURATION_S + COUNTED_RUN_GRACE_S of measured time, whichever comes
// first. Hitting the time cap is not a failure: the run prints a `capped:` line
// and writes its real measured numbers, and the driver's report flags a client
// that held less than 95% of the target rate.
#define COUNTED_RUN_GRACE_S 10
static bool run_capped = false;
// Synchronous send rejections: the client refused a record before enqueueing it
// (v2: an rd_kafka_producev error other than a retried QUEUE_FULL; v3: a
// send_with_callback error). No delivery report follows, so the record is not
// counted and the send loop retries it. A persistent rejection (e.g.
// MSG_SIZE_TOO_LARGE for a VALUE_SIZE above message.max.bytes) would make that
// retry spin at 100% CPU, so the rule is: MAX_CONSECUTIVE_SEND_REJECTIONS
// rejections in a row, with no successful send in between, stop the send loop
// and fail the run (the summary and results.json are still written). Isolated
// rejections are logged but do not fail the run. Written only by the sending
// thread.
#define MAX_CONSECUTIVE_SEND_REJECTIONS 1000
static long send_rejections = 0;
static long last_rejection_log_ns = 0;
// Latency histogram (ms resolution) for the p99 computation, mirroring the Rust
// test. Written only by the single record-completed task and read after that
// task is joined, so no locking is needed.
static long latency_hist[PERF_MAX_LATENCY_MS + 2];
typedef void * test_Producer_t;
typedef void * test_Future_t;
static pthread_t record_thread;
static bool record_running = false;
#ifdef HAVE_RDKAFKA
static pthread_t poll_thread;
static bool poll_running = false;
#endif
static bool interrupted = false;

typedef struct {
    uint8_t* key;
    uint8_t* value;
} Message;

#ifdef HAVE_RDKAFKA
// v2 per-message future: one struct that is both the producev() opaque and
// the completion handle. The delivery-report callback fills the metadata,
// stamps `done_ns`, and release-stores `done`; the completion thread
// acquire-loads `done` and then reads the fields. `topic` borrows the
// rd_kafka_topic_name() pointer (valid until rd_kafka_destroy, which runs
// only after the completion drain has joined), so the only per-message
// allocation is this struct. Keeping it to one
// allocation lets the completion thread keep pace with the producer at max
// rate, so its backlog cannot turn into reported latency.
typedef struct {
    int64_t offset;
    int32_t partition;
    const char* topic;
    int64_t timestamp;
    rd_kafka_resp_err_t err;
    // Delivery-report timestamp (CLOCK_MONOTONIC ns). Latency is computed as
    // done_ns - start_time, so completion-thread lag can never inflate it.
    long done_ns;
    atomic_bool done;
} V2Future;
#endif

typedef struct {
    test_Future_t future;
    long start_time;
} ProducedMessage;

typedef struct {
    void** items;
    size_t head;
    size_t tail;
    size_t capacity;
    size_t cnt;
    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
    bool closed;
} Queue;

static perf_Metrics metrics;

static test_Future_t (*test_send) (test_Producer_t producer,
    Message *message);
// Blocks until the future completes, verifies it, and reports the completion
// timestamp (CLOCK_MONOTONIC ns) through done_ns_out so latency is measured
// send -> completion, independent of how far behind the completion thread is.
// Both backends report the timestamp taken in their delivery callback (v2: the
// librdkafka delivery report; v3: the send_with_callback callback).
static bool (*test_verify_future) (test_Future_t future, long *done_ns_out);


#ifdef HAVE_RDKAFKA
// rd_kafka_conf_set, logging a failure (unknown property or invalid value).
// Returns false on failure so the caller does not run with the default.
static bool conf_set(rd_kafka_conf_t *conf, const char *name, const char *value) {
    char errstr[512];
    if (rd_kafka_conf_set(conf, name, value, errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        fprintf(stderr, "Invalid librdkafka configuration %s: %s\n", name, errstr);
        return false;
    }
    return true;
}

#endif

// Logs a synchronous send rejection (see send_rejections), rate-limited to the
// first one and then at most one line per second carrying the running total, so
// a persistent rejection cannot flood stderr.
static void log_send_rejection(const char *reason) {
    send_rejections++;
    long now = perf_now_ns();
    if (send_rejections == 1 || now - last_rejection_log_ns >= 1000000000L) {
        fprintf(stderr, "Send rejected: %s (%ld rejection(s) so far)\n",
                reason ? reason : "Unknown error", send_rejections);
        last_rejection_log_ns = now;
    }
}

static bool verify_record_metadata(const kafka_producer_RecordMetadata_t* metadata) {
    if (!DO_VERIFY) {
        verified++;
        return true;
    }

    if (!metadata) {
        fprintf(stderr, "RecordMetadata is NULL\n");
        return false;
    }

    int64_t offset = kafka_producer_RecordMetadata_offset(metadata);
    int32_t partition = kafka_producer_RecordMetadata_partition(metadata);
    const char* topic = kafka_producer_RecordMetadata_topic(metadata);
    int64_t timestamp = kafka_producer_RecordMetadata_timestamp(metadata);

    if (offset < 0) {
        fprintf(stderr, "Invalid offset: %" PRId64 "\n", offset);
        return false;
    }

    if (partition < 0) {
        fprintf(stderr, "Invalid partition: %d\n", partition);
        return false;
    }

    if (!topic || strcmp(topic, TOPIC) != 0) {
        fprintf(stderr, "Topic mismatch: expected '%s', got '%s'\n",
                TOPIC, topic ? topic : "NULL");
        return false;
    }

    if (timestamp < 0) {
        fprintf(stderr, "Invalid timestamp: %" PRId64 "\n", timestamp);
        return false;
    }

    verified++;
    return true;
}

// Rust client C bindings backend (v3): KafkaProducer over confluent_kafka.h.
// The producer owns an internal async runtime, so no polling thread is needed.
// Each send carries a delivery callback that stamps the ack time, so latency
// does not depend on when the completion thread reaches the record's future
// (head-of-line blocking on an earlier future would otherwise inflate it).
//
// `test_Producer_t` is the `kafka_producer_KafkaProducer_t` class handle; the
// sends go through its `Producer` interface view, a borrowed pointer valid
// until the class handle is destroyed, cached here so the per-message path
// does not re-derive it.
static const kafka_producer_Producer_t *v3_producer_view = NULL;

typedef struct {
    kafka_common_KafkaFuture_t *future;
    // Ack timestamp (CLOCK_MONOTONIC ns), release-stored by test_v3_dr; 0 until
    // the callback has fired.
    atomic_long done_ns;
} V3Future;

// The delivery callbacks are queued on the producer's callback vector, so a
// dedicated pump thread drains it whenever the notify hook reports it went
// non-empty: the ack is stamped when the record completes, not when the
// completion thread's `KafkaFuture_get` reaches it. The pump state is static,
// so a hook firing after the pump stopped only signals an unused condvar.
static pthread_t v3_pump_thread;
static pthread_mutex_t v3_pump_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t v3_pump_cond = PTHREAD_COND_INITIALIZER;
static bool v3_pump_pending = false;
static bool v3_pump_stop = false;
static bool v3_pump_running = false;

static void v3_pump_notify(void *opaque) {
    (void)opaque;
    pthread_mutex_lock(&v3_pump_mutex);
    v3_pump_pending = true;
    pthread_cond_signal(&v3_pump_cond);
    pthread_mutex_unlock(&v3_pump_mutex);
}

static void *v3_pump_loop(void *arg) {
    const kafka_producer_Producer_t *view = (const kafka_producer_Producer_t *)arg;
    for (;;) {
        pthread_mutex_lock(&v3_pump_mutex);
        while (!v3_pump_pending && !v3_pump_stop) {
            pthread_cond_wait(&v3_pump_cond, &v3_pump_mutex);
        }
        bool stop = v3_pump_stop;
        v3_pump_pending = false;
        pthread_mutex_unlock(&v3_pump_mutex);
        if (stop) break;
        while (kafka_producer_Producer__execute_callbacks(view) > 0) {
        }
    }
    return NULL;
}

static void v3_pump_start(const kafka_producer_Producer_t *view) {
    v3_pump_stop = false;
    v3_pump_pending = false;
    kafka_producer_Producer__set_callbacks_notify(view, v3_pump_notify, NULL);
    pthread_create(&v3_pump_thread, NULL, v3_pump_loop, (void *)view);
    v3_pump_running = true;
}

// Joined before the producer is destroyed; `v3_drain_owed` then runs what is
// still queued, since the destroy runs none.
// Runs the producer's queued callbacks on this thread until
// `__pending_callbacks` reads 0, which also counts a notify hook call until it
// returned: a `_destroy` while the hook runs aborts.
static void v3_drain_owed(const kafka_producer_Producer_t *view) {
    while (kafka_producer_Producer__pending_callbacks(view) > 0) {
        if (kafka_producer_Producer__execute_callbacks(view) == 0) {
            struct timespec pause = {0, 1000 * 1000};
            nanosleep(&pause, NULL);
        }
    }
}

static void v3_pump_stop_and_join(void) {
    if (!v3_pump_running) return;
    pthread_mutex_lock(&v3_pump_mutex);
    v3_pump_stop = true;
    pthread_cond_signal(&v3_pump_cond);
    pthread_mutex_unlock(&v3_pump_mutex);
    pthread_join(v3_pump_thread, NULL);
    v3_pump_running = false;
}

// Delivery callback, run once per record by whichever thread drains the
// callback vector (normally the pump). The metadata and error are borrowed for
// the call; the result itself is read through the future, which completes
// only after this report, so done_ns is set by the time `KafkaFuture_get`
// returns.
static void test_v3_dr(void *self_, const kafka_producer_RecordMetadata_t *metadata,
                       const kafka_common_Error_t *error, const kafka_CancellationToken_t *cancellation_token, int64_t callback_id) {
    (void)cancellation_token;
    (void)metadata;
    (void)error;
    V3Future *f = (V3Future *)self_;
    atomic_store_explicit(&f->done_ns, perf_now_ns(), memory_order_release);
    kafka_producer_Producer__set_callback_result(v3_producer_view, callback_id, NULL, NULL);
}

static test_Future_t test_v3_send(test_Producer_t producer, Message *message) {
    (void)producer;
    kafka_common_Error_t *error = NULL;
    // NULL serializers: key and value are `kafka_Bytes_t` views, read while
    // the blocking send runs, so the stack copies below suffice.
    kafka_Bytes_t key = { message->key, (int32_t)KEY_SIZE };
    kafka_Bytes_t value = { message->value, (int32_t)VALUE_SIZE };
    kafka_producer_ProducerRecord_t *record =
        kafka_producer_ProducerRecord_with_key(TOPIC, KEY_SIZE > 0 ? &key : NULL, &value);
    V3Future *f = calloc(1, sizeof(V3Future));
    atomic_init(&f->done_ns, 0);
    kafka_producer_Callback_t *callback = kafka_producer_Callback_new(f, test_v3_dr);
    // The send consumes the callback handle, whatever the outcome.
    f->future = kafka_producer_Producer_send_with_callback(v3_producer_view, record, callback, NULL, &error);
    kafka_producer_ProducerRecord_destroy(record);
    // A synchronous failure (validation error or closed producer) is not
    // transient: report it as a rejection and let the send loop apply its
    // bounded-rejection rule rather than retrying here forever. The callback
    // may still fire once, if the record reached the accumulator, so the
    // V3Future is leaked rather than freed.
    if (error || f->future == NULL) {
        log_send_rejection(error ? kafka_common_Error_message(error)
                                 : "send_with_callback returned no future");
        if (error) kafka_common_Error_destroy(error);
        return NULL;
    }
    return f;
}

static bool test_v3_verify_future(test_Future_t future, long *done_ns_out) {
    V3Future *v3 = (V3Future *)future;
    kafka_common_KafkaFuture_t *f = v3->future;
    kafka_common_Error_t* error = NULL;
    void *value = kafka_common_KafkaFuture_get(f, NULL, &error);
    // The future completes only after the callback reported, and the callback
    // stores done_ns before reporting, so it is set here.
    long done_ns = atomic_load_explicit(&v3->done_ns, memory_order_acquire);
    *done_ns_out = done_ns != 0 ? done_ns : perf_now_ns();
    free(v3);

    if (error) {
        const char* msg = kafka_common_Error_message(error);
        fprintf(stderr, "Send error: %s\n", msg ? msg : "Unknown error");
        kafka_common_Error_destroy(error);
        kafka_common_KafkaFuture_destroy(f);
        return false;
    }

    // The RecordMetadata is borrowed from the future: destroying the future
    // frees it, and it is never passed to RecordMetadata_destroy.
    const kafka_producer_RecordMetadata_t* metadata = (const kafka_producer_RecordMetadata_t*)value;
    if (!verify_record_metadata(metadata)) {
        fprintf(stderr, "RecordMetadata verification failed\n");
        kafka_common_KafkaFuture_destroy(f);
        return false;
    }

    kafka_common_KafkaFuture_destroy(f);
    return true;
}

#ifdef HAVE_RDKAFKA
static bool verify_rdkafka_message(V2Future* rkmetadata) {
    if (!DO_VERIFY) {
        verified++;
        return true;
    }

    if (!rkmetadata) {
        fprintf(stderr, "rkmetadata is NULL\n");
        return false;
    }

    int64_t offset = rkmetadata->offset;
    int32_t partition = rkmetadata->partition;
    const char* topic = rkmetadata->topic;
    int64_t timestamp = rkmetadata->timestamp;

    if (offset < 0) {
        fprintf(stderr, "Invalid offset: %" PRId64 "\n", offset);
        return false;
    }

    if (partition < 0) {
        fprintf(stderr, "Invalid partition: %d\n", partition);
        return false;
    }

    if (!topic || strcmp(topic, TOPIC) != 0) {
        fprintf(stderr, "Topic mismatch: expected '%s', got '%s'\n",
                TOPIC, topic ? topic : "NULL");
        return false;
    }

    if (timestamp < 0) {
        fprintf(stderr, "Invalid timestamp: %" PRId64 "\n", timestamp);
        return false;
    }

    verified++;
    return true;
}

#endif

static void queue_init(Queue* q, size_t capacity);
static bool queue_push(Queue* q, void* item);
static void queue_destroy(Queue* q);
static bool queue_pop(Queue* q, void ** item, int timeout_ms);
static size_t queue_size(Queue* q);


#ifdef HAVE_RDKAFKA
static void test_v2_dr(rd_kafka_t *rk,
                      const rd_kafka_message_t *rkmessage,
                      void *opaque) {
    V2Future *f = rkmessage->_private;
    f->offset = rkmessage->offset;
    f->partition = rkmessage->partition;
    // Borrowed pointer: valid until rd_kafka_destroy, which runs only after
    // the completion drain has joined. No per-message strdup.
    f->topic = rd_kafka_topic_name(rkmessage->rkt);
    f->timestamp = rd_kafka_message_timestamp(rkmessage, NULL);
    f->err = rkmessage->err;
    f->done_ns = perf_now_ns();
    atomic_store_explicit(&f->done, true, memory_order_release);
}

/* PERF_LRK_STATS=1: librdkafka statistics JSON, one line per interval, for
 * stage-level debugging (per-broker rtt / int_latency / outbuf_latency /
 * batchsize, per-partition msgq). Written to stderr with a grep-able prefix. */
static int v2_stats_cb(rd_kafka_t *rk, char *json, size_t json_len, void *opaque) {
    (void)rk; (void)opaque;
    fprintf(stderr, "[STATS-C] %.*s\n", (int)json_len, json);
    return 0; /* librdkafka frees json */
}

static test_Future_t test_v2_send(test_Producer_t producer,  Message *message) {
    rd_kafka_t *rk = producer;
    rd_kafka_resp_err_t err = RD_KAFKA_RESP_ERR_NO_ERROR;
    V2Future *future = calloc(1, sizeof(V2Future));
    atomic_init(&future->done, false);

    long produce_start_ns = PERF_DEBUG_TIMING ? perf_now_ns() : 0;
    do {
        if (err == RD_KAFKA_RESP_ERR__QUEUE_FULL && !interrupted) {
            // Wait a bit before retrying
            usleep(1000);
        }
        // No RD_KAFKA_MSG_F_COPY: the payloads are the harness's pre-generated
        // buffers, which outlive delivery, so librdkafka is not asked to copy
        // them (the other clients copy the record into their buffer).
        err = rd_kafka_producev(
            rk, RD_KAFKA_V_TOPIC(TOPIC),
            RD_KAFKA_V_KEY(message->key, KEY_SIZE),
            RD_KAFKA_V_VALUE(message->value, VALUE_SIZE),
            RD_KAFKA_V_OPAQUE(future),
            // Non-blocking, retried on QUEUE_FULL above, as the Python harness
            // produces; MSG_F_BLOCK=1 blocks inside producev instead.
            RD_KAFKA_V_MSGFLAGS(V2_MSG_FLAGS),
            RD_KAFKA_V_END);
    } while (err == RD_KAFKA_RESP_ERR__QUEUE_FULL && !interrupted);
    if (PERF_DEBUG_TIMING) {
        long produce_ns = perf_now_ns() - produce_start_ns;
        /* Only blocked calls are interesting; unblocked producev is ~1us. */
        if (produce_ns > 1000000) {
            fprintf(stderr, "[TIMING][C] ts_ns=%ld tag=producev.blocked wait_ns=%ld\n",
                    produce_start_ns, produce_ns);
        }
    }
    if (err) {
        // Never enqueued, so no delivery report will fire: report the rejection
        // and let the send loop apply its bounded-rejection rule.
        log_send_rejection(rd_kafka_err2str(err));
        free(future);
        return NULL;
    }

    return future;
}

static bool test_v2_verify_future(test_Future_t future, long *done_ns_out) {
    V2Future *f = future;
    // Wait for the delivery report. The fast path (already done — the steady
    // state whenever completions are pending) is a single acquire load;
    // otherwise poll with a short sleep. The wait can never skew the
    // measurement: latency uses the DR-side done_ns, not this thread's clock.
    while (!atomic_load_explicit(&f->done, memory_order_acquire)) {
        usleep(100);
    }
    *done_ns_out = f->done_ns;

    bool ok;
    if (f->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        fprintf(stderr, "Delivery failed: %s\n", rd_kafka_err2str(f->err));
        ok = false;
    } else {
        ok = verify_rdkafka_message(f);
    }
    free(f);
    return ok;
}


#endif

static void queue_init(Queue* q, size_t capacity) {
    q->items = malloc(sizeof(void *) * capacity);
    q->head = 0;
    q->tail = 0;
    q->capacity = capacity;
    q->cnt = 0;
    q->closed = false;
    pthread_mutex_init(&q->mutex, NULL);
    pthread_cond_init(&q->not_empty, NULL);
    pthread_cond_init(&q->not_full, NULL);
}

static void queue_destroy(Queue* q) {
    pthread_mutex_destroy(&q->mutex);
    pthread_cond_destroy(&q->not_empty);
    pthread_cond_destroy(&q->not_full);
    free(q->items);
}

// Current number of queued items (thread-safe snapshot).
static size_t queue_size(Queue* q) {
    pthread_mutex_lock(&q->mutex);
    size_t n = q->cnt;
    pthread_mutex_unlock(&q->mutex);
    return n;
}

// queue_size for the metrics sampler.
static size_t queue_depth(void *queue) {
    return queue_size((Queue *)queue);
}

#define queue_full(q) (q->cnt > 0 && ((q)->tail + 1) % (q)->capacity == (q)->head)
#define queue_empty(q) (q->cnt == 0)

static bool queue_push(Queue* q, void* item) {
    pthread_mutex_lock(&q->mutex);

    if (q->closed) {
        pthread_mutex_unlock(&q->mutex);
        return false;
    }

    // The handoff queue imposes no size limit of its own: when full, grow it
    // instead of blocking. The only backpressure on in-flight messages then
    // comes from the producer client (Rust `buffer.memory` / librdkafka
    // `queue.buffering.max.*`), which already bounds how many sends can be
    // outstanding — so this queue naturally settles at the producer's buffer
    // depth rather than an arbitrary test-imposed cap.
    if (queue_full(q)) {
        size_t new_capacity = q->capacity * 2;
        void** new_items = malloc(sizeof(void*) * new_capacity);
        for (size_t i = 0; i < q->cnt; i++) {
            new_items[i] = q->items[(q->head + i) % q->capacity];
        }
        free(q->items);
        q->items = new_items;
        q->head = 0;
        q->tail = q->cnt;
        q->capacity = new_capacity;
    }

    q->items[q->tail] = item;
    bool was_empty = queue_empty(q);
    q->tail = (q->tail + 1) % q->capacity;
    q->cnt++;
    if (was_empty) {
        pthread_cond_signal(&q->not_empty);
    }
    pthread_mutex_unlock(&q->mutex);
    return true;
}

static bool queue_pop(Queue* q, void ** item, int timeout_ms) {
    pthread_mutex_lock(&q->mutex);
    if (!q->closed && q->cnt > 0) {
        *item = q->items[q->head];
        bool was_full = queue_full(q);
        q->head = (q->head + 1) % q->capacity;
        q->cnt--;
        if (was_full) {
            pthread_cond_signal(&q->not_full);
        }
        pthread_mutex_unlock(&q->mutex);
        return true;
    }

    if (timeout_ms >= 0) {
        // Absolute deadline on the condvar's clock (CLOCK_REALTIME, the
        // default), computed once so a spurious wakeup waits out the rest.
        struct timespec deadline;
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_sec += timeout_ms / 1000;
        deadline.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
        if (deadline.tv_nsec >= 1000000000L) {
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }

        while (queue_empty(q) && !q->closed) {
            if (pthread_cond_timedwait(&q->not_empty, &q->mutex, &deadline) == ETIMEDOUT)
                break;
        }
    } else {
        while (queue_empty(q) && !q->closed) {
            pthread_cond_wait(&q->not_empty, &q->mutex);
        }
    }

    if (queue_empty(q)) {
        pthread_mutex_unlock(&q->mutex);
        return false;
    }

    *item = q->items[q->head];
    bool was_full = queue_full(q);
    q->head = (q->head + 1) % q->capacity;
    q->cnt--;
    if (was_full) {
        pthread_cond_signal(&q->not_full);
    }
    pthread_mutex_unlock(&q->mutex);
    return true;
}

static void queue_close(Queue* q) {
    pthread_mutex_lock(&q->mutex);
    q->closed = true;
    pthread_cond_broadcast(&q->not_empty);
    pthread_cond_broadcast(&q->not_full);
    pthread_mutex_unlock(&q->mutex);
}

static Message* generate_message_data() {
    Message* data = malloc(sizeof(Message) * GENERATED_MESSAGE_COUNT);

    uint8_t* static_key_bytes = NULL;
    if (KEY_SIZE > 0) {
        static_key_bytes = malloc(KEY_SIZE - RANDOM_KEY);
        for (int i = 0; i < KEY_SIZE - RANDOM_KEY; i++) {
            static_key_bytes[i] = rand() % 256;
        }
    }

    uint8_t* static_value_bytes = malloc(VALUE_SIZE - RANDOM_VALUE);
    for (int i = 0; i < VALUE_SIZE - RANDOM_VALUE; i++) {
        static_value_bytes[i] = rand() % 256;
    }

    for (int i = 0; i < GENERATED_MESSAGE_COUNT; i++) {
        uint8_t* random_key_bytes = NULL;
        if (RANDOM_KEY > 0) {
            random_key_bytes = malloc(RANDOM_KEY);
            for (int j = 0; j < RANDOM_KEY; j++) {
                random_key_bytes[j] = rand() % 256;
            }
        }

        uint8_t* random_value_bytes = malloc(RANDOM_VALUE);
        for (int j = 0; j < RANDOM_VALUE; j++) {
            random_value_bytes[j] = rand() % 256;
        }

        uint8_t* key_bytes = NULL;
        if (KEY_SIZE > 0) {
            key_bytes = malloc(KEY_SIZE);
            memcpy(key_bytes, static_key_bytes, KEY_SIZE - RANDOM_KEY);
            memcpy(key_bytes + KEY_SIZE - RANDOM_KEY, random_key_bytes, RANDOM_KEY);
        }

        uint8_t* value_bytes = malloc(VALUE_SIZE);
        memcpy(value_bytes, static_value_bytes, VALUE_SIZE - RANDOM_VALUE);
        memcpy(value_bytes + VALUE_SIZE - RANDOM_VALUE, random_value_bytes, RANDOM_VALUE);

        data[i].key = key_bytes;
        data[i].value = value_bytes;

        if (random_key_bytes) free(random_key_bytes);
        free(random_value_bytes);
    }

    if (static_key_bytes) free(static_key_bytes);
    free(static_value_bytes);

    return data;
}

static void free_message_data(Message* data) {
    for (int i = 0; i < GENERATED_MESSAGE_COUNT; i++) {
        if (data[i].key) free(data[i].key);
        free(data[i].value);
    }
    free(data);
}


static void record_completed_calls(ProducedMessage* pm) {
    long done_ns = 0;
    if (!test_verify_future(pm->future, &done_ns)) {
        // A failed record still completes, but contributes no latency — like
        // the Rust and Java harnesses.
        completed_messages++;
        return;
    }

    long start_time = pm->start_time;
    completed_messages++;

    // Latency ends at the future's completion timestamp (v2: the delivery
    // report; v3: the blocking get() return), NOT at this thread's clock —
    // otherwise any backlog in this completion thread would be misreported
    // as client latency.
    long current_latency = done_ns - start_time;
    if (current_latency > max_latency) {
        max_latency = current_latency;
    }
    if (current_latency < min_latency) {
        min_latency = current_latency;
    }
    total_latency += current_latency;
    latency_samples++;

    long latency_ms = current_latency / 1000000L;
    if (latency_ms < 0) latency_ms = 0;
    if (latency_ms > PERF_MAX_LATENCY_MS + 1) latency_ms = PERF_MAX_LATENCY_MS + 1;
    latency_hist[latency_ms]++;

    perf_metrics_add_latency(&metrics, (double)(current_latency) / 1000000.0);
    perf_metrics_add_bytes_sent(&metrics, MESSAGE_SIZE);
    perf_metrics_add_messages_sent(&metrics, 1);
}

static void* record_completed_calls_thread(void* arg) {
    Queue* queue = (Queue*)arg;
    ProducedMessage *pmp = NULL;

    while (record_running && (NUM_MESSAGES <= 0 || completed_messages < NUM_MESSAGES)) {
        if (queue_pop(queue, (void**)&pmp, 1000)) {
            record_completed_calls(pmp);
            free(pmp);
        }
    }
    // Process remaining items
    while (queue_pop(queue, (void**)&pmp, 0)) {
        record_completed_calls(pmp);
        free(pmp);
    }

    return NULL;
}

#ifdef HAVE_RDKAFKA
static void *poll_rdkafka_loop(void* rk) {
    while (poll_running) {
        rd_kafka_poll(rk, 1000);
    }
    return NULL;
}

static void start_polling_rdkafka(rd_kafka_t* rk) {
    poll_running = true;
    pthread_create(&poll_thread, NULL, poll_rdkafka_loop, rk);
}

#endif

static void start_recording_completed_calls(Queue* queue) {
    record_running = true;
    pthread_create(&record_thread, NULL, record_completed_calls_thread, queue);
}

static void stop_recording_completed_calls() {
    record_running = false;
    pthread_join(record_thread, NULL);
}

static void sleep_until_rate_limit_met(long messages_sent,
        double limit_rpns) {
    long elapsed = perf_now_ns() - first_message_time;
    double expected_messages = elapsed * limit_rpns;

    if (messages_sent > expected_messages) {
        double sleep_time = (messages_sent - expected_messages) / LIMIT_RPS;
        long usleep_time = (long)(sleep_time * 1000000);
        if (usleep_time > 0)
            usleep(usleep_time);
    }
}

static const char *allocation_strategy(void);

static void run_test() {
    printf("Running C sync producer performance test ...\n");

    Message* messages = generate_message_data();
    perf_metrics_init(&metrics, METRICS_FILE);
    perf_metrics_start_collecting(&metrics);
    test_Producer_t producer;
    Queue produce_calls;

    if (CLIENT_VERSION == 3) {
        // `ProducerConfig` is built from a map of C strings; a map built in C
        // borrows its keys and values, so every formatted value needs its own
        // storage that outlives `ProducerConfig_new`.
        kafka_Map_t* properties = kafka_Map_new();
        kafka_Map_put(properties, (void*)"bootstrap.servers", (void*)BOOTSTRAP_SERVERS);
        kafka_Map_put(properties, (void*)"client.id", (void*)"perf-test-c");
        // SASL only for a SASL protocol, through `sasl.jaas.config`.
        perf_put_security(properties, &security, SSL_CA_LOCATION);
        perf_put_socket_buffers(properties);

        char buffer_memory_str[32];
        char batch_size_str[32];
        char max_request_size_str[32];
        if (!USE_DEFAULTS) {
            if (buffer_memory_bytes > 0) {
                snprintf(buffer_memory_str, sizeof(buffer_memory_str), "%" PRId64, buffer_memory_bytes);
                kafka_Map_put(properties, (void*)"buffer.memory", buffer_memory_str);
            }
            snprintf(batch_size_str, sizeof(batch_size_str), "%" PRId64, batch_size_bytes);
            kafka_Map_put(properties, (void*)"batch.size", batch_size_str);
            snprintf(max_request_size_str, sizeof(max_request_size_str), "%" PRId64, max_request_size_bytes);
            kafka_Map_put(properties, (void*)"max.request.size", max_request_size_str);
            kafka_Map_put(properties, (void*)"compression.type", (void*)COMPRESSION_TYPE);
            kafka_Map_put(properties, (void*)"linger.ms", (void*)LINGER_MS);
            // Unset, `acks` and the in-flight limit are the client defaults.
            if (ACKS) kafka_Map_put(properties, (void*)"acks", (void*)ACKS);
            kafka_Map_put(properties, (void*)"enable.idempotence", (void*)ENABLE_IDEMPOTENCE);
            if (MAX_IN_FLIGHT) {
                kafka_Map_put(properties, (void*)"max.in.flight.requests.per.connection", (void*)MAX_IN_FLIGHT);
            }
            kafka_Map_put(properties, (void*)"buffer.memory.allocation.strategy", (void*)allocation_strategy());
        }

        producer = NULL;
        kafka_common_Error_t* error = NULL;
        kafka_producer_ProducerConfig_t* config = kafka_producer_ProducerConfig_new(properties, &error);
        kafka_Map_destroy(properties);
        if (!error) {
            // NULL serializers: the record's key and value are `kafka_Bytes_t`.
            kafka_producer_KafkaProducer_t* kafka_producer = NULL;
            kafka_producer = kafka_producer_KafkaProducer_new(config, NULL, NULL, &error);
            kafka_producer_ProducerConfig_destroy(config);
            if (!error) {
                producer = kafka_producer;
                v3_producer_view = kafka_producer_KafkaProducer__as_Producer(kafka_producer);
                v3_pump_start(v3_producer_view);
            }
        }

        if (error) {
            const char* msg = kafka_common_Error_message(error);
            fprintf(stderr, "Error: %s\n", msg ? msg : "Unknown error");
            kafka_common_Error_destroy(error);
            producer = NULL;
        }
    } else {
#ifdef HAVE_RDKAFKA
        char buffer[512];
        int64_t num_messages_conf = NUM_MESSAGES > INT_MAX ? INT_MAX : NUM_MESSAGES;

        rd_kafka_conf_t* conf = rd_kafka_conf_new();
        bool conf_ok = conf_set(conf, "bootstrap.servers", BOOTSTRAP_SERVERS);
        if (security.sasl_enabled) {
            conf_ok = conf_set(conf, "security.protocol", SECURITY_PROTOCOL) && conf_ok;
            conf_ok = conf_set(conf, "sasl.mechanism", SASL_MECHANISM) && conf_ok;
            conf_ok = conf_set(conf, "sasl.username", SASL_USERNAME) && conf_ok;
            conf_ok = conf_set(conf, "sasl.password", SASL_PASSWORD) && conf_ok;
        }
        if (SSL_CA_LOCATION) {
            conf_ok = conf_set(conf, "ssl.ca.location", SSL_CA_LOCATION) && conf_ok;
        }
        const char* socket_buffer_bytes = perf_v2_socket_buffer_bytes();
        if (socket_buffer_bytes) {
            conf_ok = conf_set(conf, "socket.send.buffer.bytes", socket_buffer_bytes) && conf_ok;
            conf_ok = conf_set(conf, "socket.receive.buffer.bytes", socket_buffer_bytes) && conf_ok;
        }

        if (!USE_DEFAULTS) {
            if (BUFFER_MEMORY_MB > 0) {
                // Bounded by bytes only, as the other clients' buffer.memory:
                // lift librdkafka's message-count cap (100,000 by default).
                conf_ok = conf_set(conf, "queue.buffering.max.messages", "2147483647") && conf_ok;
                // KiB from the MiB setting directly, without a 32-bit byte count.
                snprintf(buffer, sizeof(buffer), "%" PRId64, (int64_t)BUFFER_MEMORY_MB * 1024);
                conf_ok = conf_set(conf, "queue.buffering.max.kbytes", buffer) && conf_ok;
            } else if (NUM_MESSAGES > 0) {
                snprintf(buffer, sizeof(buffer), "%" PRId64, num_messages_conf);
                conf_ok = conf_set(conf, "queue.buffering.max.messages", buffer) && conf_ok;
            }
            snprintf(buffer, sizeof(buffer), "%" PRId64, batch_size_bytes);
            conf_ok = conf_set(conf, "batch.size", buffer) && conf_ok;
            snprintf(buffer, sizeof(buffer), "%" PRId64, max_request_size_bytes);
            conf_ok = conf_set(conf, "message.max.bytes", buffer) && conf_ok;
            conf_ok = conf_set(conf, "compression.type", COMPRESSION_TYPE) && conf_ok;
            conf_ok = conf_set(conf, "linger.ms", LINGER_MS) && conf_ok;
            if (ACKS) conf_ok = conf_set(conf, "acks", ACKS) && conf_ok;
            conf_ok = conf_set(conf, "enable.idempotence", ENABLE_IDEMPOTENCE) && conf_ok;
            if (MAX_IN_FLIGHT) {
                conf_ok = conf_set(conf, "max.in.flight.requests.per.connection", MAX_IN_FLIGHT) && conf_ok;
            }
        }

        /* A/B debugging knobs: PARTITIONER (e.g. murmur2_random) and
         * STICKY_LINGER_MS (librdkafka sticky.partitioning.linger.ms; 0
         * disables sticky assignment for NULL-key messages). */
        if (getenv("PARTITIONER") != NULL) {
            char errstr[256];
            rd_kafka_conf_res_t r = rd_kafka_conf_set(conf, "partitioner", getenv("PARTITIONER"), errstr, sizeof(errstr));
            fprintf(stderr, "A/B: partitioner=%s conf_set=%d %s\n", getenv("PARTITIONER"), (int)r,
                    r == RD_KAFKA_CONF_OK ? "OK" : errstr);
        }
        if (getenv("STICKY_LINGER_MS") != NULL) {
            char errstr[256];
            rd_kafka_conf_res_t r = rd_kafka_conf_set(conf, "sticky.partitioning.linger.ms", getenv("STICKY_LINGER_MS"), errstr, sizeof(errstr));
            fprintf(stderr, "A/B: sticky.partitioning.linger.ms=%s conf_set=%d %s\n", getenv("STICKY_LINGER_MS"), (int)r,
                    r == RD_KAFKA_CONF_OK ? "OK" : errstr);
        }
        if (getenv("PERF_LRK_STATS") != NULL) {
            conf_ok = conf_set(conf, "statistics.interval.ms", "10000") && conf_ok;
            rd_kafka_conf_set_stats_cb(conf, v2_stats_cb);
        }
        rd_kafka_conf_set_dr_msg_cb(conf, test_v2_dr);

        char errstr[512];
        producer = conf_ok ? rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr)) : NULL;
        if (!producer) {
            if (conf_ok) {
                fprintf(stderr, "Failed to create librdkafka producer: %s\n", errstr);
            }
            rd_kafka_conf_destroy(conf);
        } else {
            start_polling_rdkafka(producer);
        }
#else
        producer = NULL;
#endif
    }

    if (!producer) {
        fprintf(stderr, "Failed to create producer\n");
        run_failed = true;
        free_message_data(messages);
        return;
    }


    long messages_sent = 0;
    long checkpoint_interval = 0;
    long next_checkpoint = 0;
    double limit_rpns = 0.0;
    bool warmup_succeeded = true;

    if (LIMIT_RPS > 0) {
        checkpoint_interval = LIMIT_RPS / 10;
        limit_rpns = LIMIT_RPS / 1e9;
        next_checkpoint = checkpoint_interval;
    }

    if (WARMUP_S > 0) {
        printf("Warming up for %d seconds ...\n", WARMUP_S);
        long warmup_end_time = perf_now_ns() + (long)WARMUP_S * 1000000000L;
        int i = 0;
        const char *warmup_failure = NULL;
        while (perf_now_ns() < warmup_end_time) {
            Message* message = &messages[i % GENERATED_MESSAGE_COUNT];
            test_Future_t future = test_send(producer, message);
            long warmup_done_ns = 0;
            // The warmup fails on its first failed record, rejected or not
            // verified: one send every 100 ms on an idle producer cannot be
            // rejected for load, so a rejection here is one the measured run
            // would hit too.
            if (!future) {
                warmup_failure = "a send was rejected (see above)";
                warmup_succeeded = false;
                break;
            }
            if (!test_verify_future(future, &warmup_done_ns)) {
                warmup_failure = "message verification error";
                warmup_succeeded = false;
                break;
            }
            usleep(100000);
        }
        if (!warmup_succeeded) {
            fprintf(stderr, "Warmup failed: %s\n", warmup_failure);
            run_failed = true;
            goto end;
        } else {
            printf("Warmup complete.\n");
            verified = 0;
        }
    }

    // Small initial capacity; queue_push grows it on demand, so the producer's
    // own buffer/queue size is the only backpressure (no test-imposed cap).
    queue_init(&produce_calls, 1024);
    // The producer-to-completion handoff queue ("future queue"), sampled by the
    // metrics thread to report its average/peak depth. By Little's Law the depth
    // should sit at throughput * latency (rate * W); a depth that instead grows
    // over time signals the completion side lagging — produced-but-unverified
    // futures piling up — rather than steady in-flight buffering. (Latency is
    // immune to that lag — it uses the future's own completion timestamp — but a
    // growing depth still inflates RSS and delays per-window metric attribution.)
    perf_metrics_set_queue(&metrics, queue_depth, &produce_calls);
    start_recording_completed_calls(&produce_calls);
    first_message_time = perf_now_ns();
    long current_ms = perf_now_ms();
    perf_metrics_set_measurement_start_ms(&metrics, current_ms);
    printf("Starting measured interval at %ld ms\n", current_ms);

    // Duration bound, checked before every send attempt (rejected ones
    // included): a counted run is capped at TEST_DURATION_S +
    // COUNTED_RUN_GRACE_S of measured time, a time-based run ends at
    // TEST_DURATION_S + 1 s.
    long duration_cap_ns = (long)(TEST_DURATION_S + (NUM_MESSAGES > 0 ? COUNTED_RUN_GRACE_S : 1))
        * 1000000000L;
    long consecutive_rejections = 0;
    bool continue_sending;
    if (NUM_MESSAGES > 0) {
        continue_sending = messages_sent < NUM_MESSAGES;
    } else {
        continue_sending = !interrupted;
    }
    while (continue_sending) {
        Message* message = &messages[messages_sent % GENERATED_MESSAGE_COUNT];

        long start_time = perf_now_ns();
        long duration = start_time - first_message_time;
        if (duration >= duration_cap_ns) {
            if (NUM_MESSAGES > 0) {
                run_capped = true;
            } else {
                printf("Test duration reached, %ld seconds. Interrupting...\n", duration / 1000000000L);
            }
            interrupted = true;
            break;
        }

        test_Future_t future = test_send(producer, message);
        if (!future) {
            // Rejected synchronously (already logged): retry the same record,
            // unless the rejection is persistent (see send_rejections).
            if (++consecutive_rejections >= MAX_CONSECUTIVE_SEND_REJECTIONS) {
                fprintf(stderr,
                    "%ld consecutive sends rejected with no successful send in between; "
                    "stopping the run as failed\n", consecutive_rejections);
                run_failed = true;
                break;
            }
            continue;
        }
        consecutive_rejections = 0;

        ProducedMessage *pm = calloc(1, sizeof(ProducedMessage));
        pm->future = future;
        pm->start_time = start_time;
        queue_push(&produce_calls, pm);

        messages_sent++;
        if (LIMIT_RPS > 0) {
            if (messages_sent >= next_checkpoint) {
                sleep_until_rate_limit_met(messages_sent, limit_rpns);
                next_checkpoint += checkpoint_interval;
            }
        }

        if (NUM_MESSAGES > 0) {
            continue_sending = messages_sent < NUM_MESSAGES;
        } else {
            continue_sending = !interrupted;
        }
    }

    stop_recording_completed_calls();
    queue_close(&produce_calls);
    if (messages_sent > 0 && LIMIT_RPS > 0) {
        sleep_until_rate_limit_met(messages_sent, limit_rpns);
    }
    after_ns = perf_now_ns();
    long after_ms = perf_now_ms();

    // An inconsistent summary fails the run, but the summary below is ALWAYS
    // written so the run's numbers are not lost. Every queued future is
    // drained above, so a verified/completed mismatch is a real verification
    // or delivery failure and always fails. A short count is excused only when
    // the counted-run time cap stopped the run (reported by the `capped:` line
    // below instead).
    if (verified != completed_messages) {
        fprintf(stderr, "Verified messages %ld does not match completed messages %ld\n",
            verified, completed_messages);
        run_failed = true;
    } else if (NUM_MESSAGES > 0 && !run_capped && completed_messages != NUM_MESSAGES) {
        fprintf(stderr, "Completed messages %ld does not match produced messages %ld\n",
            completed_messages, NUM_MESSAGES);
        run_failed = true;
    }

    perf_metrics_set_measurement_end_ms(&metrics, after_ms);
    long total_time_ns = after_ns - first_message_time;
    double total_time_s = total_time_ns / 1e9;
    double average_cpu, average_rss;
    double message_rate = total_time_s > 0 ? completed_messages / total_time_s : 0.0;
    perf_metrics_external_metrics_aggregations(&metrics, &average_cpu, &average_rss);

    // The time cap stopped a counted run: report it (not a failure; see
    // run_capped). The duration is the measured one written to results.json.
    if (run_capped) {
        printf("capped: sent %ld of %ld records in %.2f s (TEST_DURATION_SECONDS + %d s)\n",
            messages_sent, NUM_MESSAGES, total_time_s, COUNTED_RUN_GRACE_S);
    }
    if (send_rejections > 0) {
        fprintf(stderr, "Send rejections: %ld\n", send_rejections);
    }

    printf("End time: %ld ms\n", after_ms);
    printf("Duration: %.2f ms\n", (double)total_time_ns / 1e6);
    printf("Average CPU: %.2f %%\n",
        average_cpu);
    printf("Average RSS: %.2f KiB\n",
        average_rss / 1024.0);
    printf("CPU efficiency: %.2f msg/(s * 1%% CPU)\n",
        (double)message_rate / (average_cpu > 0.0 ? average_cpu : 1.0));
    printf("Memory efficiency: %.2f msg/(s * KB RSS)\n",
        (double)message_rate / (average_rss > 0.0 ? average_rss / 1024.0 : 1.0));
    double average_queue_size;
    size_t max_queue_size;
    perf_metrics_queue_aggregations(&metrics, &average_queue_size, &max_queue_size);
    printf("Average future queue size: %.2f\n", average_queue_size);
    printf("Max future queue size: %zu\n", max_queue_size);
    printf("Average time: %.2f ms\n",
        completed_messages > 0 ? (double)total_time_ns / completed_messages / 1e6 : 0.0);
    printf("Average rate msg/s: %.2f msg/s\n",
        message_rate);
    printf("Average rate MiB/s: %.2f MiB/s\n",
        total_time_s > 0 ? (completed_messages * MESSAGE_SIZE / (1024.0 * 1024.0)) / total_time_s : 0.0);
    // Exact avg / min / max over the records that recorded a latency (never
    // derived from the histogram buckets, which only feed the percentiles).
    double avg_latency_ms = latency_samples > 0
        ? (double)total_latency / latency_samples / 1e6
        : 0.0;
    double min_latency_ms = latency_samples > 0 ? (double)min_latency / 1e6 : 0.0;
    double max_latency_ms = latency_samples > 0 ? (double)max_latency / 1e6 : 0.0;
    printf("Average latency: %.2f ms\n", avg_latency_ms);
    printf("Max latency: %.2f ms\n", max_latency_ms);

    long p99_ms = perf_percentile_from_hist(latency_hist, PERF_MAX_LATENCY_MS + 2, 0.99);
    printf("p99 latency: %ld ms\n", p99_ms);
    // Latency budget — only asserted when set (P99_LIMIT_MS=0 disables it
    // for max-rate benchmark runs, where queueing makes per-message latency
    // moot). Mirrors the Rust producer_perf_test.
    if (P99_LIMIT_MS > 0 && p99_ms > P99_LIMIT_MS) {
        fprintf(stderr, "p99 latency %ld ms exceeds %ld ms budget\n",
            p99_ms, P99_LIMIT_MS);
        latency_budget_exceeded = true;
    }

    // Machine-readable summary, kept in sync with the other producer
    // performance tests (same file name, keys and latency_ms shape as the
    // consumer performance test's results.json; `client` identifies which
    // implementation wrote it).
    long p50_ms = perf_percentile_from_hist(latency_hist, PERF_MAX_LATENCY_MS + 2, 0.50);
    long p90_ms = perf_percentile_from_hist(latency_hist, PERF_MAX_LATENCY_MS + 2, 0.90);
    long p95_ms = perf_percentile_from_hist(latency_hist, PERF_MAX_LATENCY_MS + 2, 0.95);
    long p999_ms = perf_percentile_from_hist(latency_hist, PERF_MAX_LATENCY_MS + 2, 0.999);
    // Guard the ratios: a run that completed no messages (or measured no
    // time) must still write valid JSON, and nan / inf are not JSON numbers.
    double results_rate = total_time_s > 0 ? message_rate : 0.0;
    double results_mib_s = total_time_s > 0
        ? (completed_messages * MESSAGE_SIZE / (1024.0 * 1024.0)) / total_time_s
        : 0.0;
    perf_Results results = {
        .test = "producer",
        .client = CLIENT_VERSION == 3 ? "rust-c-ffi" : "librdkafka",
        .topic = TOPIC,
        .messages_measured = completed_messages,
        .duration_s = total_time_s,
        .throughput_msg_s = results_rate,
        .throughput_mib_s = results_mib_s,
        .latency_min = min_latency_ms,
        .latency_avg = avg_latency_ms,
        .latency_max = max_latency_ms,
        .integral_min_max = false,
        .p50 = p50_ms,
        .p90 = p90_ms,
        .p95 = p95_ms,
        .p99 = p99_ms,
        .p999 = p999_ms,
        .cpu_avg_pct = average_cpu,
        .rss_avg_kib = average_rss / 1024.0,
        .buffer_memory_allocation_strategy = CLIENT_VERSION == 3 ? allocation_strategy() : NULL,
    };
    if (perf_write_results(RESULTS_FILE, &results)) {
        printf("Results summary written to: %s\n", RESULTS_FILE);
    } else {
        // The machine-readable summary is the run's primary artifact:
        // fail the run rather than exit 0 without it.
        results_write_failed = true;
    }

    // Stop sampling the queue before destroying it: the metrics thread keeps
    // running until main stops it, so clear the pointer under the metrics lock
    // to avoid a sample after free (and a data race).
    perf_metrics_set_queue(&metrics, NULL, NULL);
    queue_destroy(&produce_calls);
end:
    if (CLIENT_VERSION == 3) {
        if (producer != NULL) {
            // close() through the interface view, then the class destroy.
            kafka_common_Error_t *error = NULL;
            kafka_producer_Producer_close(v3_producer_view, NULL, &error);
            if (error) {
                kafka_common_Error_destroy(error);
            }
            v3_pump_stop_and_join();
            v3_drain_owed(v3_producer_view);
            kafka_producer_KafkaProducer_destroy((kafka_producer_KafkaProducer_t *)producer);
            v3_producer_view = NULL;
        }
    } else {
#ifdef HAVE_RDKAFKA
        if (poll_running) {
            poll_running = false;
            pthread_join(poll_thread, NULL);
        }
        rd_kafka_destroy(producer);
#endif
    }

    free_message_data(messages);
}

// The admin client's properties: the bootstrap servers and the security
// settings, as the producer has them. The map borrows the strings.
static kafka_Map_t *admin_properties(void) {
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, (void *)"bootstrap.servers", (void *)BOOTSTRAP_SERVERS);
    perf_put_security(props, &security, SSL_CA_LOCATION);
    return props;
}

// Delete TOPIC (ignoring "does not exist"), wait 10s, create it, wait 10s,
// using the C admin client, for both the v2 and v3 backends. Replication factor
// and (unless PARTITIONS>0) partition count use the broker default (-1), so
// this works on Confluent Cloud where RF=1 is rejected. The sleeps let the
// delete/create metadata propagate. The smoke run's topic is new, so it is only
// created, with no sleep.
static void recreate_topic(void) {
    kafka_Map_t *props = admin_properties();
    kafka_admin_Admin_t *admin = perf_admin_new(props);
    kafka_Map_destroy(props);
    if (!admin) {
        fprintf(stderr, "recreate_topic: failed to create admin client\n");
        return;
    }
    char message[512];

    if (!SMOKE) {
        // --- Delete (ignore "unknown topic") ---
        printf(">>> CREATE_TOPIC: deleting topic '%s' (ignored if absent) ...\n", TOPIC);
        fflush(stdout);
        switch (perf_admin_delete_topic(admin, TOPIC, message, sizeof message)) {
        case PERF_TOPIC_DONE: printf(">>> deleted '%s'\n", TOPIC); break;
        case PERF_TOPIC_ALREADY: printf(">>> '%s' did not exist (ok)\n", TOPIC); break;
        case PERF_TOPIC_FAILED: fprintf(stderr, ">>> delete '%s' failed: %s\n", TOPIC, message); break;
        }
        printf(">>> waiting 10s after delete ...\n");
        fflush(stdout);
        sleep(10);
    }

    // --- Create (ignore "already exists") ---
    printf(">>> CREATE_TOPIC: creating topic '%s' (partitions=%d [-1=broker default], "
           "rf=broker default) ...\n", TOPIC, PARTITIONS);
    fflush(stdout);
    switch (perf_admin_create_topic(admin, TOPIC, PARTITIONS, NULL, message, sizeof message)) {
    case PERF_TOPIC_DONE: printf(">>> created '%s'\n", TOPIC); break;
    case PERF_TOPIC_ALREADY: printf(">>> '%s' already exists (ok)\n", TOPIC); break;
    case PERF_TOPIC_FAILED: fprintf(stderr, ">>> create '%s' failed: %s\n", TOPIC, message); break;
    }

    if (!SMOKE) {
        printf(">>> waiting 10s after create ...\n");
        fflush(stdout);
        sleep(10);
    }
    perf_admin_close(admin);
}

// `buffer.memory.allocation.strategy` for the v3 producer, chosen as the Rust
// test chooses it: BUFFER_MEMORY_ALLOCATION_STRATEGY when set, else
// incremental where the core runs it (no compression, a batch of at least
// 16 KiB) and full elsewhere; USE_DEFAULTS runs the client default, full.
static const char *allocation_strategy(void) {
    if (USE_DEFAULTS) {
        return "full";
    }
    if (BUFFER_MEMORY_ALLOCATION_STRATEGY) {
        return BUFFER_MEMORY_ALLOCATION_STRATEGY;
    }
    return strcasecmp(COMPRESSION_TYPE, "none") == 0 && batch_size_bytes >= 16 * 1024 ? "incremental" : "full";
}

// The value of a numeric environment variable, `fallback` when it is unset or
// empty.
static long env_long(const char *name, long fallback, long min, long max) {
    const char *value = perf_env_opt(name);
    return value ? perf_parse_env_long(name, value, min, max) : fallback;
}

// The value of a string environment variable, `fallback` when it is unset or
// empty.
static const char *env_or(const char *name, const char *fallback) {
    const char *value = perf_env_opt(name);
    return value ? value : fallback;
}

int main(void) {
    srand(time(NULL));
    double last_cpu = 0.0;
    double last_rss = 0.0;

    // Read as the Rust test reads them: on only for exactly `True`.
    DO_VERIFY = strcmp(env_or("DO_VERIFY", "True"), "True") == 0;
    if (!DO_VERIFY) {
        printf("Verification disabled\n");
    }

    const char *client_version_env = perf_env_opt("CLIENT_VERSION");
    if (client_version_env != NULL && strcmp(client_version_env, "2") == 0) {
        CLIENT_VERSION = 2;
    }
#ifndef HAVE_RDKAFKA
    if (CLIENT_VERSION == 2) {
        fprintf(stderr, "CLIENT_VERSION=2 needs the librdkafka backend, which this build left out: "
                        "librdkafka was not found when it was configured (pkg-config rdkafka)\n");
        return 2;
    }
#endif

    // No BOOTSTRAP_SERVERS: the smoke run against the compose broker, with the
    // short, rate-limited, latency-asserted defaults of the Rust test's
    // in-suite run; a variable set explicitly keeps its value.
    BOOTSTRAP_SERVERS = perf_env_opt("BOOTSTRAP_SERVERS");
    SMOKE = BOOTSTRAP_SERVERS == NULL;
    if (SMOKE) {
        snprintf(smoke_bootstrap, sizeof smoke_bootstrap, "127.0.0.1:%s", env_or("PERF_KAFKA_PORT", "19092"));
        BOOTSTRAP_SERVERS = smoke_bootstrap;
    }
    WARMUP_S = (int)env_long("WARMUP_SECONDS", SMOKE ? 0 : 120, 0, INT_MAX);
    TEST_DURATION_S = (int)env_long("TEST_DURATION_SECONDS", SMOKE ? 10 : 600, 0, INT_MAX);
    P99_LIMIT_MS = env_long("P99_LIMIT_MS", SMOKE ? 70 : 0, 0, LONG_MAX);
    RESULTS_FILE = env_or("RESULTS_FILE", RESULTS_FILE);
    METRICS_FILE = env_or("METRICS_FILE", METRICS_FILE);

    perf_security_from_env(&security);
    SSL_CA_LOCATION = perf_env_opt("SSL_CA_LOCATION");

    const char *create_topic_env = perf_env_opt("CREATE_TOPIC");
    if (create_topic_env != NULL &&
        (strcmp(create_topic_env, "False") == 0 || strcmp(create_topic_env, "0") == 0)) {
        CREATE_TOPIC = false;
    }
    PARTITIONS = (int)env_long("PARTITIONS", PARTITIONS, -1, INT_MAX);

    // Passed to the client as given, as the Rust test does.
    ENABLE_IDEMPOTENCE = env_or("ENABLE_IDEMPOTENCE", ENABLE_IDEMPOTENCE);
    ACKS = perf_env_opt("ACKS");
    MAX_IN_FLIGHT = perf_env_opt("MAX_IN_FLIGHT");
    COMPRESSION_TYPE = env_or("COMPRESSION_TYPE", COMPRESSION_TYPE);

    PERF_DEBUG_TIMING = perf_env_opt("PERF_DEBUG_TIMING") != NULL && strcmp(getenv("PERF_DEBUG_TIMING"), "1") == 0;
#ifdef HAVE_RDKAFKA
    const char *msg_f_block_env = perf_env_opt("MSG_F_BLOCK");
    if (msg_f_block_env != NULL &&
        (strcmp(msg_f_block_env, "1") == 0 || strcmp(msg_f_block_env, "True") == 0 ||
         strcmp(msg_f_block_env, "true") == 0)) {
        V2_MSG_FLAGS = RD_KAFKA_MSG_F_BLOCK;
    }
#endif
    BUFFER_MEMORY_MB = (int)env_long("BUFFER_MEMORY", BUFFER_MEMORY_MB, 1, MAX_BUFFER_MEMORY_MB);
    BUFFER_MEMORY_ALLOCATION_STRATEGY = perf_env_opt("BUFFER_MEMORY_ALLOCATION_STRATEGY");

    // KiB, kept to a byte count that fits 32 bits.
    BATCH_SIZE_KB = (int)env_long("BATCH_SIZE", BATCH_SIZE_KB, 1, INT_MAX / 1024);
    MAX_REQUEST_SIZE_KB = (int)env_long("MAX_REQUEST_SIZE", MAX_REQUEST_SIZE_KB, 1, INT_MAX / 1024);
    LINGER_MS = env_or("LINGER_MS", LINGER_MS);

    USE_DEFAULTS = strcmp(env_or("USE_DEFAULTS", "False"), "True") == 0;
    if (USE_DEFAULTS) {
        printf("USE_DEFAULTS: true (client defaults; tuning knobs omitted)\n");
    }

    KEY_SIZE = env_long("KEY_SIZE", KEY_SIZE, 0, INT_MAX);
    VALUE_SIZE = env_long("VALUE_SIZE", VALUE_SIZE, 0, INT_MAX);

    MESSAGE_SIZE = KEY_SIZE + VALUE_SIZE;
    RANDOM_KEY = (int)(KEY_SIZE * RANDOMNESS);
    RANDOM_VALUE = (int)(VALUE_SIZE * RANDOMNESS);

    if (security.sasl_enabled) {
        printf("SASL authentication enabled\n");
    }

    // In 64 bits, so every BUFFER_MEMORY passes through unchanged (librdkafka
    // takes it in KiB, computed from BUFFER_MEMORY_MB where it is set).
    buffer_memory_bytes = BUFFER_MEMORY_MB > 0 ? (int64_t)BUFFER_MEMORY_MB * 1024 * 1024 : BUFFER_MEMORY_MB;
    if (CLIENT_VERSION == 3) {
        batch_size_bytes = BATCH_SIZE_KB * 1024L;
        if (MAX_REQUEST_SIZE_KB > 0) {
            max_request_size_bytes = MAX_REQUEST_SIZE_KB * 1024L;
        } else {
            max_request_size_bytes = batch_size_bytes * 64L;
        }
    } else {
        batch_size_bytes = BATCH_SIZE_KB < 1024 ? 1024 * 1024 : BATCH_SIZE_KB * 1024;
        if (MAX_REQUEST_SIZE_KB > 0) {
            max_request_size_bytes = MAX_REQUEST_SIZE_KB * 1024L;
        } else {
            max_request_size_bytes = batch_size_bytes * 64L;
        }
    }
    if (max_request_size_bytes > 8 * 1024 * 1024) {
        max_request_size_bytes = 8 * 1024 * 1024;
    }

    printf("Key size: %ld bytes\n", KEY_SIZE);
    printf("Value size: %ld bytes\n", VALUE_SIZE);
    printf("Bootstrap servers: %s%s\n", BOOTSTRAP_SERVERS, SMOKE ? " (smoke run, compose broker)" : "");
    printf("Enable idempotence: %s\n", ENABLE_IDEMPOTENCE);
    printf("Acks: %s\n", ACKS ? ACKS : "default");
    printf("Max in flight requests: %s\n", MAX_IN_FLIGHT ? MAX_IN_FLIGHT : "default");
    printf("Compression type: %s\n", COMPRESSION_TYPE);
    if (buffer_memory_bytes < 0)
         printf("Buffer memory: default\n");
    else
        printf("Buffer memory: %" PRId64 " MB\n", buffer_memory_bytes / (1024L * 1024L));
    if (CLIENT_VERSION == 3) {
        printf("Effective buffer.memory.allocation.strategy: %s\n", allocation_strategy());
    }
    printf("Batch size: %" PRId64 " KB\n", batch_size_bytes / 1024);
    printf("Max request size: %" PRId64 " KB\n", max_request_size_bytes / 1024);
    printf("Linger ms: %s\n", LINGER_MS);

    if (CLIENT_VERSION == 2) {
#ifdef HAVE_RDKAFKA
        test_send = test_v2_send;
        test_verify_future = test_v2_verify_future;
        printf("Using librdkafka producer (v2)\n");
#endif
    } else {
        test_send = test_v3_send;
        test_verify_future = test_v3_verify_future;
        printf("Using Rust C bindings producer (v3)\n");
    }

    TOPIC = env_or("TOPIC_NAME", TOPIC);
    if (SMOKE) {
        // A topic of its own, as the Rust test's in-suite run has.
        snprintf(smoke_topic, sizeof smoke_topic, "%s-%ld", TOPIC, perf_now_ms());
        TOPIC = smoke_topic;
    }
    printf("Using topic name: %s\n", TOPIC);

    NUM_MESSAGES = env_long("NUM_MESSAGES", NUM_MESSAGES, 0, LONG_MAX);
    LIMIT_RPS = env_long("LIMIT_RPS", SMOKE ? 100 : 0, 0, INT_MAX);
    if (LIMIT_RPS > 0) {
        NUM_MESSAGES = LIMIT_RPS * TEST_DURATION_S; // Run for TEST_DURATION_S seconds
        printf("Producing %ld messages at %ld msg/s\n",
            NUM_MESSAGES, LIMIT_RPS);
    } else {
        if (NUM_MESSAGES == 0)
            printf("Producing at max rate for %d seconds\n",
                TEST_DURATION_S);
        else
            printf("Producing %ld messages at max rate\n",
                NUM_MESSAGES);
    }
    TOTAL_SIZE = NUM_MESSAGES * MESSAGE_SIZE;
    TOTAL_SIZE_MB = TOTAL_SIZE / (1024.0 * 1024.0);

    // Optionally start from a clean topic (delete + re-create) before producing;
    // after every setting is read, so an invalid one changes nothing.
    if (CREATE_TOPIC) {
        recreate_topic();
    }

    run_test();

    printf("Waiting for final metrics collection...\n");
    fflush(stdout);
    sleep(10);
    perf_metrics_external_metrics_last_values(&metrics,
        &last_cpu, &last_rss);
    printf("Final CPU: %.2f %%\n", last_cpu);
    printf("Final RSS: %.2f KiB\n", last_rss / 1024.0);
    perf_metrics_stop_collecting(&metrics);
    printf("Done\n");

    if (run_failed) {
        fprintf(stderr, "Run failed (see above)\n");
    }
    return (latency_budget_exceeded || results_write_failed || run_failed) ? 1 : 0;
}
