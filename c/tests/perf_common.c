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

// See perf_common.h.

#include "perf_common.h"

#include <errno.h>
#include <limits.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

// Linux USER_HZ — clock ticks per second used to convert /proc/self/stat
// utime/stime into CPU seconds. Effectively always 100 on Linux.
#define USER_HZ 100.0

long perf_now_ms(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (tv.tv_sec * 1000L) + (tv.tv_usec / 1000L);
}

long perf_now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (ts.tv_sec * 1000000000L) + ts.tv_nsec;
}

long perf_parse_env_long(const char *name, const char *value, long min, long max) {
    char *end = NULL;
    errno = 0;
    long v = strtol(value, &end, 10);
    if (errno != 0 || end == value || *end != '\0' || v < min || v > max) {
        fprintf(stderr, "Invalid %s=%s: expected a whole number from %ld to %ld\n", name, value, min, max);
        exit(2);
    }
    return v;
}

const char *perf_env_opt(const char *name) {
    const char *value = getenv(name);
    return value != NULL && value[0] != '\0' ? value : NULL;
}

static long read_busy_ticks(void) {
    FILE *fp = fopen("/proc/self/stat", "r");
    if (fp == NULL) return 0;
    char buf[4096];
    char *line = fgets(buf, sizeof(buf), fp);
    fclose(fp);
    if (line == NULL) return 0;
    // The comm field (field 2) is wrapped in parens and may contain spaces and
    // ')', so start parsing after the final ')'. utime is field 14, stime
    // field 15, i.e. indices 11 and 12 of the whitespace-split remainder.
    char *rparen = strrchr(buf, ')');
    if (rparen == NULL) return 0;
    char *rest = rparen + 1;
    long utime = 0, stime = 0;
    int idx = 0;
    char *saveptr = NULL;
    for (char *tok = strtok_r(rest, " \t\n", &saveptr); tok != NULL; tok = strtok_r(NULL, " \t\n", &saveptr)) {
        if (idx == 11) {
            utime = atol(tok);
        } else if (idx == 12) {
            stime = atol(tok);
            break;
        }
        idx++;
    }
    return utime + stime;
}

static long read_rss_bytes(void) {
    FILE *fp = fopen("/proc/self/status", "r");
    if (fp == NULL) return 0;
    char line[256];
    long rss = 0;
    while (fgets(line, sizeof(line), fp) != NULL) {
        if (strncmp(line, "VmRSS:", 6) == 0) {
            rss = atol(line + 6) * 1024; // value is in kB
            break;
        }
    }
    fclose(fp);
    return rss;
}

void perf_proc_sampler_init(perf_ProcSampler *s) {
    s->prev_busy_ticks = read_busy_ticks();
    s->prev_time_ns = perf_now_ns();
}

void perf_proc_sampler_sample(perf_ProcSampler *s, double *cpu_percent, long *rss_bytes) {
    long busy = read_busy_ticks();
    long now = perf_now_ns();
    double dt = (double)(now - s->prev_time_ns) / 1e9;
    long dticks = busy - s->prev_busy_ticks;
    if (dticks < 0) dticks = 0;
    s->prev_busy_ticks = busy;
    s->prev_time_ns = now;
    *cpu_percent = dt > 0.0 ? ((double)dticks / USER_HZ) / dt * 100.0 : 0.0;
    *rss_bytes = read_rss_bytes();
}

long perf_percentile_from_hist(const long *hist, size_t len, double p) {
    long total = 0;
    for (size_t i = 0; i < len; i++) {
        total += hist[i];
    }
    if (total == 0) {
        return 0;
    }
    long target = (long)ceil((double)total * p);
    long cum = 0;
    for (size_t i = 0; i < len; i++) {
        cum += hist[i];
        if (cum >= target) {
            return (long)i;
        }
    }
    return (long)(len - 1);
}

void perf_histogram_init(perf_Histogram *h, long max_index) {
    h->buckets = calloc((size_t)max_index + 1, sizeof(uint64_t));
    if (h->buckets == NULL) {
        abort();
    }
    h->max_index = max_index;
    h->count = 0;
    h->sum = 0.0;
    h->min = LONG_MAX;
    h->max = LONG_MIN;
    h->lo = max_index;
    h->hi = 0;
}

void perf_histogram_free(perf_Histogram *h) {
    free(h->buckets);
    h->buckets = NULL;
}

void perf_histogram_reset(perf_Histogram *h) {
    if (h->count > 0) {
        memset(h->buckets + h->lo, 0, (size_t)(h->hi - h->lo + 1) * sizeof(uint64_t));
    }
    h->count = 0;
    h->sum = 0.0;
    h->min = LONG_MAX;
    h->max = LONG_MIN;
    h->lo = h->max_index;
    h->hi = 0;
}

void perf_histogram_record(perf_Histogram *h, long value) {
    long idx = value < 0 ? 0 : (value > h->max_index ? h->max_index : value);
    h->buckets[idx]++;
    if (idx < h->lo) h->lo = idx;
    if (idx > h->hi) h->hi = idx;
    h->count++;
    h->sum += (double)(value > 0 ? value : 0);
    if (value < h->min) h->min = value;
    if (value > h->max) h->max = value;
}

long perf_histogram_min(const perf_Histogram *h) {
    return h->count == 0 ? 0 : h->min;
}

long perf_histogram_max(const perf_Histogram *h) {
    return h->count == 0 ? 0 : h->max;
}

double perf_histogram_avg(const perf_Histogram *h) {
    return h->count == 0 ? 0.0 : h->sum / (double)h->count;
}

double perf_histogram_stddev(const perf_Histogram *h) {
    if (h->count == 0) {
        return 0.0;
    }
    double mean = h->sum / (double)h->count;
    double var = 0.0;
    for (long i = h->lo; i <= h->hi; i++) {
        uint64_t c = h->buckets[i];
        if (c > 0) {
            double d = (double)i - mean;
            var += (double)c * d * d;
        }
    }
    return sqrt(var / (double)h->count);
}

long perf_histogram_percentile(const perf_Histogram *h, double pct) {
    if (h->count == 0) {
        return 0;
    }
    uint64_t target = (uint64_t)ceil(pct / 100.0 * (double)h->count);
    uint64_t cumulative = 0;
    for (long i = h->lo; i <= h->hi; i++) {
        cumulative += h->buckets[i];
        if (cumulative >= target) {
            return i;
        }
    }
    return h->hi;
}

static void bucket_init(perf_Bucket *bucket) {
    bucket->total = 0.0;
    bucket->count = 0;
    bucket->max = -INFINITY;
}

static void bucket_add(perf_Bucket *bucket, double measurement) {
    bucket->total += measurement;
    bucket->count++;
    if (measurement > bucket->max) {
        bucket->max = measurement;
    }
}

static double bucket_average(perf_Bucket *bucket) {
    if (bucket->count == 0) return 0.0;
    return bucket->total / bucket->count;
}

void perf_metrics_init(perf_Metrics *m, const char *path) {
    m->file = fopen(path, "w");
    if (m->file == NULL) {
        fprintf(stderr, "Failed to open metrics file\n");
        exit(1);
    }

    bucket_init(&m->latency);
    memset(m->latency_pct_hist, 0, sizeof(m->latency_pct_hist));
    bucket_init(&m->bytes);
    bucket_init(&m->messages);
    bucket_init(&m->rss);
    bucket_init(&m->cpu);
    m->window_start_ms = perf_now_ms();
    m->measurement_start_ms = LONG_MIN;
    m->measurement_end_ms = LONG_MIN;
    m->running = false;
    m->total_external_metrics = 0;
    m->last_cpu = 0.0;
    m->last_rss = 0.0;
    m->total_cpu = 0.0;
    m->total_rss = 0.0;
    m->total_queue_samples = 0;
    m->total_queue_size = 0.0;
    m->max_queue_size = 0;
    m->queue_depth = NULL;
    m->queue_ctx = NULL;
    pthread_mutex_init(&m->mutex, NULL);
    // Establish the CPU/RSS sampling baseline so the first window measures a
    // ~1 s interval rather than the whole process lifetime.
    perf_proc_sampler_init(&m->sampler);
}

static void print_double(char *str, size_t size, double f) {
    if (isinf(f)) {
        snprintf(str, size, f > 0 ? "inf" : "-inf");
    } else {
        snprintf(str, size, "%.10f", f);
    }
}

static void print_long(char *str, size_t size, long f) {
    if (f == LONG_MIN) {
        snprintf(str, size, "-inf");
    } else {
        snprintf(str, size, "%ld", f);
    }
}

// The JSON object of one bucket: average, max, total and count, as strings.
static void print_bucket(FILE *file, const char *name, double avg, double max, double total, long count) {
    char a[100], b[100], c[100], d[100];
    print_double(a, sizeof a, avg);
    print_double(b, sizeof b, max);
    print_double(c, sizeof c, total);
    print_long(d, sizeof d, count);
    fprintf(file, "\"%s\":{\"average\":\"%s\",\"max\":\"%s\",\"total\":\"%s\",\"count\":\"%s\"", name, a, b, c, d);
}

static void metrics_rollover(perf_Metrics *m) {
    pthread_mutex_lock(&m->mutex);

    long current_window_start = m->window_start_ms;
    m->window_start_ms = perf_now_ms();

    double lat_avg = bucket_average(&m->latency);
    double lat_max = m->latency.max;
    double lat_total = m->latency.total;
    long lat_count = m->latency.count;

    double bytes_avg = bucket_average(&m->bytes);
    double bytes_max = m->bytes.max;
    double bytes_total = m->bytes.total;
    long bytes_count = m->bytes.count;

    double msgs_avg = bucket_average(&m->messages);
    double msgs_max = m->messages.max;
    double msgs_total = m->messages.total;
    long msgs_count = m->messages.count;

    // Interval CPU% (for this window only) and current RSS from /proc/self.
    double cpu;
    long rss;
    perf_proc_sampler_sample(&m->sampler, &cpu, &rss);

    if (cpu >= 0.0) {
        bucket_add(&m->cpu, cpu);
    }

    if (rss >= 0) {
        bucket_add(&m->rss, (double)rss);
    }

    double cpu_avg = bucket_average(&m->cpu);
    double cpu_max = m->cpu.max;
    double cpu_total = m->cpu.total;
    long cpu_count = m->cpu.count;

    double rss_avg = bucket_average(&m->rss);
    double rss_max = m->rss.max;
    double rss_total = m->rss.total;
    long rss_count = m->rss.count;

    m->last_cpu = cpu_max;
    m->last_rss = rss_max;

    // Accumulate CPU/RSS into the run summary over the MEASURED interval only
    // (measurement started and not yet ended); warmup/cooldown windows are
    // excluded. Under the mutex so the measurement markers are read race-free.
    if (m->measurement_start_ms != LONG_MIN && m->measurement_end_ms == LONG_MIN) {
        m->total_external_metrics++;
        m->total_cpu += cpu;
        m->total_rss += (double)rss;
        // Sample the handoff/future queue depth. Lock order is m->mutex then the
        // queue's own lock; no thread takes them in the opposite order, so this
        // is deadlock-free.
        if (m->queue_depth != NULL) {
            size_t qsz = m->queue_depth(m->queue_ctx);
            m->total_queue_size += (double)qsz;
            m->total_queue_samples++;
            if (qsz > m->max_queue_size) {
                m->max_queue_size = qsz;
            }
        }
    }

    // Per-window latency percentiles, then reset the window histogram.
    long lat_p50 = perf_percentile_from_hist(m->latency_pct_hist, PERF_MAX_LATENCY_MS + 2, 0.50);
    long lat_p90 = perf_percentile_from_hist(m->latency_pct_hist, PERF_MAX_LATENCY_MS + 2, 0.90);
    long lat_p99 = perf_percentile_from_hist(m->latency_pct_hist, PERF_MAX_LATENCY_MS + 2, 0.99);
    long lat_p999 = perf_percentile_from_hist(m->latency_pct_hist, PERF_MAX_LATENCY_MS + 2, 0.999);
    memset(m->latency_pct_hist, 0, sizeof(m->latency_pct_hist));

    bucket_init(&m->latency);
    bucket_init(&m->bytes);
    bucket_init(&m->messages);
    bucket_init(&m->rss);
    bucket_init(&m->cpu);

    long window_end = m->window_start_ms;
    long measurement_start = m->measurement_start_ms;
    long measurement_end = m->measurement_end_ms;
    pthread_mutex_unlock(&m->mutex);

    char p50[100], p90[100], p99[100], p999[100], start[100], end[100], mstart[100], mend[100];
    print_long(p50, sizeof p50, lat_p50);
    print_long(p90, sizeof p90, lat_p90);
    print_long(p99, sizeof p99, lat_p99);
    print_long(p999, sizeof p999, lat_p999);
    print_long(start, sizeof start, current_window_start);
    print_long(end, sizeof end, window_end);
    print_long(mstart, sizeof mstart, measurement_start);
    print_long(mend, sizeof mend, measurement_end);

    fputc('{', m->file);
    print_bucket(m->file, "rss", rss_avg, rss_max, rss_total, rss_count);
    fputs("},", m->file);
    print_bucket(m->file, "cpu", cpu_avg, cpu_max, cpu_total, cpu_count);
    fputs("},", m->file);
    print_bucket(m->file, "latency", lat_avg, lat_max, lat_total, lat_count);
    fprintf(m->file, ",\"p50\":\"%s\",\"p90\":\"%s\",\"p99\":\"%s\",\"p999\":\"%s\"},", p50, p90, p99, p999);
    print_bucket(m->file, "bytes", bytes_avg, bytes_max, bytes_total, bytes_count);
    fputs("},", m->file);
    print_bucket(m->file, "messages", msgs_avg, msgs_max, msgs_total, msgs_count);
    fprintf(m->file,
            "},\"window_start_ms\":\"%s\",\"window_end_ms\":\"%s\","
            "\"measurement_start_ms\":\"%s\",\"measurement_end_ms\":\"%s\"}\n",
            start, end, mstart, mend);
    fflush(m->file);
}

void perf_metrics_external_metrics_aggregations(perf_Metrics *m, double *average_cpu, double *average_rss) {
    pthread_mutex_lock(&m->mutex);
    *average_cpu = m->total_external_metrics > 0 ? m->total_cpu / m->total_external_metrics : 0.0;
    *average_rss = m->total_external_metrics > 0 ? m->total_rss / m->total_external_metrics : 0.0;
    pthread_mutex_unlock(&m->mutex);
}

void perf_metrics_queue_aggregations(perf_Metrics *m, double *average_queue_size, size_t *max_queue_size) {
    pthread_mutex_lock(&m->mutex);
    *average_queue_size = m->total_queue_samples > 0 ? m->total_queue_size / m->total_queue_samples : 0.0;
    *max_queue_size = m->max_queue_size;
    pthread_mutex_unlock(&m->mutex);
}

void perf_metrics_external_metrics_last_values(perf_Metrics *m, double *last_cpu, double *last_rss) {
    pthread_mutex_lock(&m->mutex);
    *last_cpu = m->last_cpu;
    *last_rss = m->last_rss;
    pthread_mutex_unlock(&m->mutex);
}

static void *metrics_thread_func(void *arg) {
    perf_Metrics *m = (perf_Metrics *)arg;
    while (m->running) {
        sleep(1);
        if (m->running) {
            // Cumulative CPU/RSS for the summary are accumulated inside
            // metrics_rollover, scoped to the measured interval only.
            metrics_rollover(m);
        }
    }
    return NULL;
}

void perf_metrics_start_collecting(perf_Metrics *m) {
    if (m->running) return;
    m->running = true;
    pthread_create(&m->thread, NULL, metrics_thread_func, m);
}

void perf_metrics_stop_collecting(perf_Metrics *m) {
    m->running = false;
    if (m->thread) {
        pthread_join(m->thread, NULL);
    }
    fclose(m->file);
}

void perf_metrics_add_latency(perf_Metrics *m, double latency_ms) {
    pthread_mutex_lock(&m->mutex);
    bucket_add(&m->latency, latency_ms);
    long idx = (long)latency_ms;
    if (idx < 0) idx = 0;
    if (idx > PERF_MAX_LATENCY_MS + 1) idx = PERF_MAX_LATENCY_MS + 1;
    m->latency_pct_hist[idx]++;
    pthread_mutex_unlock(&m->mutex);
}

void perf_metrics_add_bytes_sent(perf_Metrics *m, long bytes) {
    pthread_mutex_lock(&m->mutex);
    bucket_add(&m->bytes, (double)bytes);
    pthread_mutex_unlock(&m->mutex);
}

void perf_metrics_add_messages_sent(perf_Metrics *m, long messages) {
    pthread_mutex_lock(&m->mutex);
    bucket_add(&m->messages, (double)messages);
    pthread_mutex_unlock(&m->mutex);
}

void perf_metrics_set_measurement_start_ms(perf_Metrics *m, long ms) {
    pthread_mutex_lock(&m->mutex);
    m->measurement_start_ms = ms;
    pthread_mutex_unlock(&m->mutex);
}

void perf_metrics_set_measurement_end_ms(perf_Metrics *m, long ms) {
    pthread_mutex_lock(&m->mutex);
    m->measurement_end_ms = ms;
    pthread_mutex_unlock(&m->mutex);
}

void perf_metrics_set_queue(perf_Metrics *m, size_t (*queue_depth)(void *ctx), void *ctx) {
    pthread_mutex_lock(&m->mutex);
    m->queue_depth = queue_depth;
    m->queue_ctx = ctx;
    pthread_mutex_unlock(&m->mutex);
}

bool perf_write_results(const char *path, const perf_Results *r) {
    FILE *fp = fopen(path, "w");
    if (fp == NULL) {
        fprintf(stderr, "Failed to write %s\n", path);
        return false;
    }
    fprintf(fp,
            "{\n"
            "  \"test\": \"%s\",\n"
            "  \"client\": \"%s\",\n"
            "  \"topic\": \"%s\",\n"
            "  \"messages_measured\": %ld,\n"
            "  \"duration_s\": %.2f,\n"
            "  \"throughput_msg_s\": %.2f,\n"
            "  \"throughput_mib_s\": %.2f,\n",
            r->test, r->client, r->topic, r->messages_measured, r->duration_s, r->throughput_msg_s,
            r->throughput_mib_s);
    if (r->integral_min_max) {
        fprintf(fp, "  \"latency_ms\": {\"min\": %ld, \"avg\": %.2f, ", (long)r->latency_min, r->latency_avg);
    } else {
        fprintf(fp, "  \"latency_ms\": {\"min\": %.2f, \"avg\": %.2f, ", r->latency_min, r->latency_avg);
    }
    fprintf(fp, "\"p50\": %ld, \"p90\": %ld, \"p95\": %ld, \"p99\": %ld, \"p999\": %ld, ", r->p50, r->p90, r->p95,
            r->p99, r->p999);
    if (r->integral_min_max) {
        fprintf(fp, "\"max\": %ld},\n", (long)r->latency_max);
    } else {
        fprintf(fp, "\"max\": %.2f},\n", r->latency_max);
    }
    fprintf(fp, "  \"cpu_avg_pct\": %.2f,\n  \"rss_avg_kib\": %.2f", r->cpu_avg_pct, r->rss_avg_kib);
    if (r->buffer_memory_allocation_strategy != NULL) {
        fprintf(fp, ",\n  \"buffer_memory_allocation_strategy\": \"%s\"", r->buffer_memory_allocation_strategy);
    }
    fprintf(fp, "\n}\n");
    if (fclose(fp) != 0) {
        fprintf(stderr, "Failed to write %s\n", path);
        return false;
    }
    return true;
}

void perf_security_from_env(perf_Security *s) {
    s->security_protocol = perf_env_opt("SECURITY_PROTOCOL");
    s->sasl_mechanism = perf_env_opt("SASL_MECHANISM");
    s->sasl_username = perf_env_opt("SASL_USERNAME");
    s->sasl_password = perf_env_opt("SASL_PASSWORD");
    bool sasl_protocol = s->security_protocol != NULL && (strcmp(s->security_protocol, "SASL_PLAINTEXT") == 0 ||
                                                          strcmp(s->security_protocol, "SASL_SSL") == 0);
    s->sasl_enabled =
        sasl_protocol && s->sasl_mechanism != NULL && s->sasl_username != NULL && s->sasl_password != NULL;
    s->jaas_config[0] = '\0';
    if (s->sasl_enabled) {
        snprintf(s->jaas_config, sizeof(s->jaas_config),
                 "org.apache.kafka.common.security.plain.PlainLoginModule required \n\tusername=\"%s\" "
                 "\n\tpassword=\"%s\";",
                 s->sasl_username, s->sasl_password);
    }
}

void perf_put_security(kafka_Map_t *props, const perf_Security *s, const char *ssl_ca_location) {
    if (s->sasl_enabled) {
        kafka_Map_put(props, (void *)"security.protocol", (void *)s->security_protocol);
        kafka_Map_put(props, (void *)"sasl.mechanism", (void *)s->sasl_mechanism);
        kafka_Map_put(props, (void *)"sasl.jaas.config", (void *)s->jaas_config);
    }
    if (ssl_ca_location != NULL) {
        kafka_Map_put(props, (void *)"ssl.truststore.location", (void *)ssl_ca_location);
        kafka_Map_put(props, (void *)"ssl.truststore.type", (void *)"PEM");
    }
}

const char *perf_socket_buffer_bytes(void) {
    const char *value = perf_env_opt("SOCKET_BUFFER_BYTES");
    if (value == NULL) return NULL;
    char *end = NULL;
    errno = 0;
    long parsed = strtol(value, &end, 10);
    if (errno != 0 || end == value || *end != '\0' || parsed < -1 || parsed > INT_MAX) {
        fprintf(stderr, "SOCKET_BUFFER_BYTES must be -1 or a byte count, got '%s'\n", value);
        exit(2);
    }
    return value;
}

void perf_put_socket_buffers(kafka_Map_t *props) {
    const char *value = perf_socket_buffer_bytes();
    if (value == NULL) return;
    kafka_Map_put(props, (void *)"send.buffer.bytes", (void *)value);
    kafka_Map_put(props, (void *)"receive.buffer.bytes", (void *)value);
}

const char *perf_v2_socket_buffer_bytes(void) {
    const char *value = perf_socket_buffer_bytes();
    if (value == NULL) return NULL;
    return strcmp(value, "-1") == 0 ? "0" : value;
}

static void error_message(const kafka_common_Error_t *error, char *message, size_t size) {
    const char *text = kafka_common_Error_message(error);
    snprintf(message, size, "%s", text != NULL ? text : "unknown error");
}

kafka_admin_Admin_t *perf_admin_new(const kafka_Map_t *props) {
    kafka_common_Error_t *error = NULL;
    kafka_admin_AdminClientConfig_t *config = kafka_admin_AdminClientConfig_new(props, &error);
    kafka_admin_Admin_t *admin = NULL;
    if (error == NULL) {
        admin = kafka_admin_AdminClient_create(config, &error);
        kafka_admin_AdminClientConfig_destroy(config);
    }
    if (error != NULL) {
        char message[512];
        error_message(error, message, sizeof message);
        fprintf(stderr, "failed to create the admin client: %s\n", message);
        kafka_common_Error_destroy(error);
        return NULL;
    }
    return admin;
}

void perf_admin_close(kafka_admin_Admin_t *admin) {
    if (admin == NULL) {
        return;
    }
    kafka_admin_Admin_close(admin, NULL);
    // `_destroy` runs no callback: run those the close left queued first.
    while (kafka_admin_Admin__pending_callbacks(admin) > 0) {
        if (kafka_admin_Admin__execute_callbacks(admin) == 0) {
            struct timespec pause = {0, 1000 * 1000};
            nanosleep(&pause, NULL);
        }
    }
    kafka_admin_Admin_destroy(admin);
}

// Waits for `future` and classifies its outcome; `already` tells the error
// meaning there was nothing to do.
static perf_TopicOutcome topic_outcome(kafka_common_KafkaFuture_t *future,
                                       bool (*already)(const kafka_common_Error_t *), char *message, size_t size) {
    kafka_common_Error_t *error = NULL;
    kafka_common_KafkaFuture_get(future, NULL, &error);
    kafka_common_KafkaFuture_destroy(future);
    if (error == NULL) {
        return PERF_TOPIC_DONE;
    }
    perf_TopicOutcome outcome = already(error) ? PERF_TOPIC_ALREADY : PERF_TOPIC_FAILED;
    error_message(error, message, size);
    kafka_common_Error_destroy(error);
    return outcome;
}

static bool unknown_topic(const kafka_common_Error_t *error) {
    return kafka_common_Error_is_unknown_topic_or_partition_error(error);
}

static bool topic_exists(const kafka_common_Error_t *error) {
    return kafka_common_Error_is_topic_exists_error(error);
}

perf_TopicOutcome perf_admin_delete_topic(const kafka_admin_Admin_t *admin, const char *topic, char *message,
                                          size_t size) {
    kafka_List_t *topics = kafka_List_new();
    kafka_List_add(topics, (void *)topic);
    kafka_admin_DeleteTopicsResult_t *result = kafka_admin_Admin_delete_topics_with_string_slice(admin, topics);
    kafka_List_destroy(topics);
    perf_TopicOutcome outcome = topic_outcome(kafka_admin_DeleteTopicsResult_all(result), unknown_topic, message, size);
    kafka_admin_DeleteTopicsResult_destroy(result);
    return outcome;
}

perf_TopicOutcome perf_admin_create_topic(const kafka_admin_Admin_t *admin, const char *topic, int32_t partitions,
                                          const kafka_Map_t *configs, char *message, size_t size) {
    kafka_admin_NewTopic_t *new_topic = kafka_admin_NewTopic_with_num_partitions_replication_factor(topic, partitions, -1);
    if (configs != NULL) {
        kafka_admin_NewTopic_set_configs(new_topic, configs);
    }
    kafka_List_t *topics = kafka_List_new();
    kafka_List_add(topics, new_topic);
    kafka_admin_CreateTopicsResult_t *result = kafka_admin_Admin_create_topics(admin, topics);
    kafka_List_destroy(topics);
    perf_TopicOutcome outcome = topic_outcome(kafka_admin_CreateTopicsResult_all(result), topic_exists, message, size);
    kafka_admin_CreateTopicsResult_destroy(result);
    kafka_admin_NewTopic_destroy(new_topic);
    return outcome;
}
