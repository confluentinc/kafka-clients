/*
 * Copyright 2025 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * Helpers shared between the C binding test binaries.
 *
 * No Rust thread ever runs a C callback (CLAUDE.md §4, "Async variants of
 * blocking methods"): the `_cb` completions, the delivery callbacks and the
 * interface methods a `_cb` operation triggers (a consumer's rebalance
 * listener, say) are queued on the client's callback vector, and
 * `<Client>__execute_callbacks` runs them on the thread that calls it. A test
 * therefore pumps the vector itself; `callback_pump_t` below does that, woken
 * by the notify hook the client fires once each time the vector goes from
 * empty to non-empty. The pump is client-agnostic: `callback_pump_install`
 * binds it to a producer, `consumer_callback_pump_install` to a consumer,
 * `admin_callback_pump_install` to an admin client.
 *
 * A client may be destroyed only when none of its functions runs, and the
 * notify hook is one: it runs on a Rust thread and may still be running just
 * after it signalled the pump, so a `_destroy` right after a drain can abort.
 * A test that uses the queue therefore destroys its client as a binding
 * does, with the `_err` twin of the `_destroy`, which fails, leaving the
 * handle valid, while a hook call runs or the client still owes callbacks:
 * `client_destroy_settled` and `callback_pump_destroy_client` run what is
 * queued and try again until it is accepted.
 */

#ifndef CONFLUENT_KAFKA_TEST_SUPPORT_H
#define CONFLUENT_KAFKA_TEST_SUPPORT_H

#include <confluent_kafka.h>
/* The callback queue, the `_cb` functions and the asynchronous callbacks,
 * which confluent_kafka.h leaves to the header for language bindings: this
 * file tests them next to the C API. A C program includes
 * confluent_kafka.h alone. */
#include <confluent_kafka_bindings_only.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include "unity.h"

/* Spins up to ~5s for `*flag` to reach `expected`. Returns 1 on success. */
static inline int wait_for(atomic_int *flag, int expected) {
    for (int i = 0; i < 5000; i++) {
        if (atomic_load(flag) >= expected) {
            return 1;
        }
        struct timespec ts = {0, 1000000}; /* 1ms */
        nanosleep(&ts, NULL);
    }
    return atomic_load(flag) >= expected;
}

/* The bound every wait below uses, in milliseconds. */
#define CALLBACK_PUMP_TIMEOUT_MS 5000

/* A client's callback pump: the notify hook installed by
 * `callback_pump_install` / `consumer_callback_pump_install` only signals the
 * condition variable (the hook may schedule, never run callbacks);
 * `callback_pump_until` waits on it and drains the vector with the client's
 * `__execute_callbacks` on the calling thread. */
typedef struct {
    const void *client;                        /* the producer, consumer or admin view */
    int32_t (*execute)(const void *client);    /* its `__execute_callbacks` */
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    int signalled;        /* notify firings not yet consumed by a pump */
    atomic_int notified;  /* total notify firings, for assertions */
    atomic_int executed;  /* sum of what execute_callbacks returned */
} callback_pump_t;

/* The `<Client>_callbacks_notify_fn_t` of a pump (both clients share the
 * `void (*)(void *opaque)` shape). */
static inline void callback_pump_notify(void *opaque) {
    callback_pump_t *pump = (callback_pump_t *)opaque;
    pthread_mutex_lock(&pump->mutex);
    pump->signalled++;
    atomic_fetch_add(&pump->notified, 1);
    pthread_cond_signal(&pump->cond);
    pthread_mutex_unlock(&pump->mutex);
}

static inline int32_t callback_pump_execute_producer(const void *client) {
    return kafka_producer_Producer__execute_callbacks((const kafka_producer_Producer_t *)client);
}

static inline int32_t callback_pump_execute_consumer(const void *client) {
    return kafka_consumer_Consumer__execute_callbacks((const kafka_consumer_Consumer_t *)client);
}

static inline int32_t callback_pump_execute_admin(const void *client) {
    return kafka_admin_Admin__execute_callbacks((const kafka_admin_Admin_t *)client);
}

static inline void callback_pump_init(callback_pump_t *pump, const void *client,
                                      int32_t (*execute)(const void *client)) {
    pump->client = client;
    pump->execute = execute;
    pthread_mutex_init(&pump->mutex, NULL);
    pthread_cond_init(&pump->cond, NULL);
    pump->signalled = 0;
    atomic_init(&pump->notified, 0);
    atomic_init(&pump->executed, 0);
}

/* Initializes `pump` and installs its notify hook on `producer`. `pump` must
 * outlive the producer handle (or be uninstalled with a different hook). */
static inline void callback_pump_install(callback_pump_t *pump,
                                         const kafka_producer_Producer_t *producer) {
    callback_pump_init(pump, producer, callback_pump_execute_producer);
    kafka_producer_Producer__set_callbacks_notify(producer, callback_pump_notify, pump);
}

/* The consumer twin of `callback_pump_install`: `consumer` is any
 * `kafka_consumer_Consumer_t` (a KafkaConsumer's or a mock's `__as_Consumer`
 * view). */
static inline void consumer_callback_pump_install(callback_pump_t *pump,
                                                  const kafka_consumer_Consumer_t *consumer) {
    callback_pump_init(pump, consumer, callback_pump_execute_consumer);
    kafka_consumer_Consumer__set_callbacks_notify(consumer, callback_pump_notify, pump);
}

/* The admin twin of `callback_pump_install`: `admin` is any
 * `kafka_admin_Admin_t` (a KafkaAdminClient's handle or a mock's `__as_Admin`
 * view). */
static inline void admin_callback_pump_install(callback_pump_t *pump, const kafka_admin_Admin_t *admin) {
    callback_pump_init(pump, admin, callback_pump_execute_admin);
    kafka_admin_Admin__set_callbacks_notify(admin, callback_pump_notify, pump);
}

static inline void callback_pump_destroy(callback_pump_t *pump) {
    pthread_cond_destroy(&pump->cond);
    pthread_mutex_destroy(&pump->mutex);
}

/* Waits (at most CALLBACK_PUMP_TIMEOUT_MS in total) for the notify hook to
 * fire, without running anything. Returns 1 if it fired, 0 on timeout. The
 * consumed signal is accounted for, so a following `callback_pump_until` does
 * not need a second notify to drain what was announced. */
static inline int callback_pump_wait_notify(callback_pump_t *pump) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += CALLBACK_PUMP_TIMEOUT_MS / 1000;
    int fired = 0;
    pthread_mutex_lock(&pump->mutex);
    while (pump->signalled == 0) {
        if (pthread_cond_timedwait(&pump->cond, &pump->mutex, &deadline) != 0) {
            break;
        }
    }
    if (pump->signalled > 0) {
        fired = 1;
    }
    pthread_mutex_unlock(&pump->mutex);
    return fired;
}

/* Runs `execute_callbacks` once, accumulating the returned count. The signal
 * is consumed before the drain, so a notify fired during it (a callback the
 * drain ran queued another one) stays for the next wait instead of being
 * erased with the one the drain answered. */
static inline int32_t callback_pump_execute(callback_pump_t *pump) {
    pthread_mutex_lock(&pump->mutex);
    pump->signalled = 0;
    pthread_mutex_unlock(&pump->mutex);
    int32_t executed = pump->execute(pump->client);
    atomic_fetch_add(&pump->executed, executed);
    return executed;
}

/* Pumps until `*flag` reaches `expected`: waits for the notify hook (bounded
 * by CALLBACK_PUMP_TIMEOUT_MS overall), drains the vector on this thread,
 * re-checks. Returns 1 on success, 0 on timeout. */
static inline int callback_pump_until(callback_pump_t *pump, atomic_int *flag, int expected) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += CALLBACK_PUMP_TIMEOUT_MS / 1000;
    while (atomic_load(flag) < expected) {
        pthread_mutex_lock(&pump->mutex);
        int timed_out = 0;
        while (pump->signalled == 0 && !timed_out) {
            if (pthread_cond_timedwait(&pump->cond, &pump->mutex, &deadline) != 0) {
                timed_out = 1;
            }
        }
        pthread_mutex_unlock(&pump->mutex);
        callback_pump_execute(pump);
        if (timed_out && atomic_load(flag) < expected) {
            return 0;
        }
    }
    return 1;
}

/* The `_err` twins of the clients' `_destroy`, which
 * confluent_kafka_bindings.h declares: that header cannot be included next to
 * confluent_kafka.h, so the tests of the queue declare the six they destroy
 * their clients with. A twin stores the error in `*out_err`, which must point
 * at NULL, where the `_destroy` itself aborts, and the handle stays valid. */
void kafka_producer_KafkaProducer_destroy_err(kafka_producer_KafkaProducer_t *self_, kafka_common_Error_t **out_err);
void kafka_producer_MockProducer_destroy_err(kafka_producer_MockProducer_t *self_, kafka_common_Error_t **out_err);
void kafka_consumer_KafkaConsumer_destroy_err(kafka_consumer_KafkaConsumer_t *self_, kafka_common_Error_t **out_err);
void kafka_consumer_MockConsumer_destroy_err(kafka_consumer_MockConsumer_t *self_, kafka_common_Error_t **out_err);
void kafka_admin_Admin_destroy_err(kafka_admin_Admin_t *self_, kafka_common_Error_t **out_err);
void kafka_admin_MockAdminClient_destroy_err(kafka_admin_MockAdminClient_t *self_, kafka_common_Error_t **out_err);

/* One of those twins over an untyped handle, for the helpers below. */
typedef void (*client_destroy_err_fn)(void *handle, kafka_common_Error_t **out_err);

static inline void destroy_err_kafka_producer(void *handle, kafka_common_Error_t **out_err) {
    kafka_producer_KafkaProducer_destroy_err((kafka_producer_KafkaProducer_t *)handle, out_err);
}

static inline void destroy_err_mock_producer(void *handle, kafka_common_Error_t **out_err) {
    kafka_producer_MockProducer_destroy_err((kafka_producer_MockProducer_t *)handle, out_err);
}

static inline void destroy_err_kafka_consumer(void *handle, kafka_common_Error_t **out_err) {
    kafka_consumer_KafkaConsumer_destroy_err((kafka_consumer_KafkaConsumer_t *)handle, out_err);
}

static inline void destroy_err_mock_consumer(void *handle, kafka_common_Error_t **out_err) {
    kafka_consumer_MockConsumer_destroy_err((kafka_consumer_MockConsumer_t *)handle, out_err);
}

static inline void destroy_err_admin(void *handle, kafka_common_Error_t **out_err) {
    kafka_admin_Admin_destroy_err((kafka_admin_Admin_t *)handle, out_err);
}

static inline void destroy_err_mock_admin(void *handle, kafka_common_Error_t **out_err) {
    kafka_admin_MockAdminClient_destroy_err((kafka_admin_MockAdminClient_t *)handle, out_err);
}

/* Destroys the client behind `handle` as a binding does: runs what is queued
 * with `execute` on this thread, tries `destroy_err`, and again each
 * millisecond (at most CALLBACK_PUMP_TIMEOUT_MS) while it is refused: a
 * notify hook call still runs, or the client still owes callbacks. So every
 * callback fires once before the destroy. Returns 1 once the client is
 * destroyed, 0 on timeout, the handle then still valid. Call it once the
 * client is closed, or owes nothing a close would end, and with no call of
 * the test's own into the client in flight. */
static inline int client_destroy_settled(const void *client, int32_t (*execute)(const void *client), void *handle,
                                         client_destroy_err_fn destroy_err) {
    for (int i = 0; i < CALLBACK_PUMP_TIMEOUT_MS; i++) {
        execute(client);
        kafka_common_Error_t *refused = NULL;
        destroy_err(handle, &refused);
        if (refused == NULL) {
            return 1;
        }
        kafka_common_Error_destroy(refused);
        struct timespec pause = {0, 1000 * 1000}; /* 1ms */
        nanosleep(&pause, NULL);
    }
    return 0;
}

/* `client_destroy_settled` on the pump's client; what it runs is added to
 * `executed`. */
static inline int callback_pump_destroy_client(callback_pump_t *pump, void *handle,
                                               client_destroy_err_fn destroy_err) {
    for (int i = 0; i < CALLBACK_PUMP_TIMEOUT_MS; i++) {
        callback_pump_execute(pump);
        kafka_common_Error_t *refused = NULL;
        destroy_err(handle, &refused);
        if (refused == NULL) {
            return 1;
        }
        kafka_common_Error_destroy(refused);
        struct timespec pause = {0, 1000 * 1000}; /* 1ms */
        nanosleep(&pause, NULL);
    }
    return 0;
}

/* For a test that destroys with callbacks queued on purpose, which the
 * `_destroy` itself drops: waits (at most CALLBACK_PUMP_TIMEOUT_MS), running
 * nothing, until `destroy_err` is refused for the callbacks the client owes
 * alone, so the notify hook call that announced them has returned and the
 * `_destroy` that follows does not abort for it. Returns 1 then, the handle
 * still valid; 0 on timeout, or when the twin destroyed the client because it
 * owed nothing. */
static inline int client_owes_callbacks_only(void *handle, client_destroy_err_fn destroy_err) {
    for (int i = 0; i < CALLBACK_PUMP_TIMEOUT_MS; i++) {
        kafka_common_Error_t *refused = NULL;
        destroy_err(handle, &refused);
        if (refused == NULL) {
            return 0;
        }
        int owes = strstr(kafka_common_Error_message(refused), " called while the client still owes ") != NULL;
        kafka_common_Error_destroy(refused);
        if (owes) {
            return 1;
        }
        struct timespec pause = {0, 1000 * 1000}; /* 1ms */
        nanosleep(&pause, NULL);
    }
    return 0;
}

/* Fails the test with the error's message when a fallible call stored an
 * error in `err`, which it frees; `what` names the call. A fallible function
 * takes a trailing `kafka_common_Error_t **out_err` that must point at NULL
 * on entry and is written only on failure, so a test declares
 * `kafka_common_Error_t *err = NULL;`, passes `&err` and checks it here. */
static inline void assert_ok(kafka_common_Error_t *err, const char *what) {
    if (err != NULL) {
        char msg[256];
        snprintf(msg, sizeof msg, "%s failed: %s", what, kafka_common_Error_message(err));
        kafka_common_Error_destroy(err);
        TEST_FAIL_MESSAGE(msg);
    }
}

/* Asserts that an owned string a `_to_string` export returned equals
 * `expected`, then frees it with `kafka_string_destroy`. */
static inline void assert_owned_string(const char *expected, char *actual) {
    TEST_ASSERT_NOT_NULL(actual);
    TEST_ASSERT_EQUAL_STRING(expected, actual);
    kafka_string_destroy(actual);
}

/* The consumer's state reads (`assignment`, `subscription`, `paused`,
 * `current_lag`, `group_metadata`) fail with LOCAL_CONCURRENT_MODIFICATION
 * only while another call holds the consumer, as Java's `acquire()` throws
 * `ConcurrentModificationException`. These wrappers are for a test reading
 * with nothing else in flight: any error fails the test. */
static inline kafka_List_t *consumer_assignment(kafka_consumer_Consumer_t *consumer) {
    kafka_common_Error_t *err = NULL;
    kafka_List_t *out = kafka_consumer_Consumer_assignment(consumer, &err);
    assert_ok(err, "assignment");
    return out;
}

static inline kafka_List_t *consumer_subscription(kafka_consumer_Consumer_t *consumer) {
    kafka_common_Error_t *err = NULL;
    kafka_List_t *out = kafka_consumer_Consumer_subscription(consumer, &err);
    assert_ok(err, "subscription");
    return out;
}

static inline kafka_List_t *consumer_paused(kafka_consumer_Consumer_t *consumer) {
    kafka_common_Error_t *err = NULL;
    kafka_List_t *out = kafka_consumer_Consumer_paused(consumer, &err);
    assert_ok(err, "paused");
    return out;
}

/* `current_lag` for a lag Java reports present: asserts the presence flag is
 * 1 and returns the lag, which may be negative. */
static inline int64_t consumer_current_lag(kafka_consumer_Consumer_t *consumer,
                                           const kafka_common_TopicPartition_t *tp) {
    kafka_common_Error_t *err = NULL;
    int64_t out = 0;
    int8_t present = kafka_consumer_Consumer_current_lag(consumer, tp, &out, NULL, &err);
    assert_ok(err, "current_lag");
    TEST_ASSERT_EQUAL_INT8(1, present);
    return out;
}

static inline kafka_consumer_ConsumerGroupMetadata_t *consumer_group_metadata(
    kafka_consumer_Consumer_t *consumer) {
    kafka_common_Error_t *err = NULL;
    kafka_consumer_ConsumerGroupMetadata_t *out = kafka_consumer_Consumer_group_metadata(consumer, &err);
    assert_ok(err, "group_metadata");
    return out;
}

/* What a `current_lag_cb` completion observed: the presence flag (0 for Java's
 * empty `OptionalLong`, or beside an error), the lag (0 when not present) and
 * the owned error, if any, kept for the test to classify and free. Both twins' completions
 * (`kafka_consumer_Consumer_current_lag_cb_t`,
 * `kafka_consumer_ConsumerHandle_current_lag_cb_t`) share this shape. */
typedef struct {
    atomic_int fired;
    int8_t present;
    int64_t value;
    kafka_common_Error_t *error;
} lag_completion_t;

static inline void lag_completion_init(lag_completion_t *c) {
    c->present = -1;
    c->value = -1;
    c->error = NULL;
    atomic_init(&c->fired, 0);
}

static inline void on_lag(int8_t present, int64_t lag, kafka_common_Error_t *error, void *opaque) {
    lag_completion_t *c = (lag_completion_t *)opaque;
    c->present = present;
    c->value = lag;
    c->error = error;
    atomic_fetch_add(&c->fired, 1);
}

#endif /* CONFLUENT_KAFKA_TEST_SUPPORT_H */
