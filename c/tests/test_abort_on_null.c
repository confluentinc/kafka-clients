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

// C tests for confluent_kafka.h, the header for C users: a function with no
// error channel given a NULL mandatory argument aborts the process with
// Java's message on stderr, rather than crashing on the NULL, and so does a
// client's `_destroy` that is a violated precondition. Each case runs in a
// forked child, which the parent expects to die of SIGABRT.
#include <confluent_kafka.h>
/* The callback queue, the `_cb` functions and the asynchronous callbacks,
 * which confluent_kafka.h leaves to the header for language bindings: this
 * file tests them next to the C API. A C program includes
 * confluent_kafka.h alone. */
#include <confluent_kafka_bindings_only.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <time.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <unistd.h>
#include "unity.h"
#include "test_filter.h"

void setUp(void) {}
void tearDown(void) {}

/* Runs `body` in a child and asserts the child was killed by SIGABRT. */
static void assert_child_aborts(void (*body)(void)) {
    pid_t pid = fork();
    TEST_ASSERT_TRUE(pid >= 0);
    if (pid == 0) {
        body();
        /* Reached only if the call returned: exit cleanly so the parent fails. */
        _exit(0);
    }
    int status = 0;
    TEST_ASSERT_EQUAL_INT(pid, waitpid(pid, &status, 0));
    TEST_ASSERT_TRUE_MESSAGE(WIFSIGNALED(status), "the child returned instead of aborting");
    TEST_ASSERT_EQUAL_INT(SIGABRT, WTERMSIG(status));
}

static void uuid_to_string_of_null(void) {
    kafka_string_destroy(kafka_common_Uuid_to_string(NULL));
}

/* A plain function given a NULL handle: "self_ must not be null", then abort. */
static void test_null_handle_aborts(void) {
    assert_child_aborts(uuid_to_string_of_null);
}

static void uuid_from_string_with_null_out_err(void) {
    kafka_common_Uuid_destroy(kafka_common_Uuid_from_string(NULL, NULL));
}

/* A fallible function given a NULL out_err has nowhere to store its error. */
static void test_null_out_err_aborts(void) {
    assert_child_aborts(uuid_from_string_with_null_out_err);
}

/* Destroying NULL stays a no-op: it is not a mandatory argument. */
static void test_destroy_of_null_is_a_no_op(void) {
    kafka_common_Uuid_destroy(NULL);
    kafka_string_destroy(NULL);
}

/* The notify hook of `destroy_while_the_hook_runs`: it waits for the mutex
 * the destroying thread holds, as a hook signalling a condition variable
 * under that mutex does. */
static pthread_mutex_t hook_mutex = PTHREAD_MUTEX_INITIALIZER;
static atomic_int hook_calls = 0;

static void locking_hook(void *opaque) {
    (void)opaque;
    atomic_fetch_add(&hook_calls, 1);
    pthread_mutex_lock(&hook_mutex);
    pthread_mutex_unlock(&hook_mutex);
}

static void ignore_sent(kafka_common_KafkaFuture_t *value, kafka_common_Error_t *error, void *opaque) {
    (void)value;
    (void)error;
    (void)opaque;
}

/* A producer with no broker to reach: the record fails on the producer's
 * runtime after `max.block.ms`, so the notify hook runs on a runtime thread
 * and waits for `hook_mutex`, which this thread holds while it destroys the
 * producer. The destroy does not wait for the hook: it is a type
 * precondition, so the process aborts. */
static void destroy_while_the_hook_runs(void) {
    /* A destroy that waited for the hook would deadlock: SIGALRM ends it. */
    alarm(10);
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, (void *)"bootstrap.servers", (void *)"127.0.0.1:1");
    kafka_Map_put(props, (void *)"max.block.ms", (void *)"100");
    kafka_common_Error_t *err = NULL;
    kafka_producer_ProducerConfig_t *config = kafka_producer_ProducerConfig_new(props, &err);
    kafka_Map_destroy(props);
    if (err != NULL) {
        _exit(2);
    }
    kafka_producer_KafkaProducer_t *producer = kafka_producer_KafkaProducer_new(config, NULL, NULL, &err);
    kafka_producer_ProducerConfig_destroy(config);
    if (err != NULL) {
        _exit(2);
    }
    const kafka_producer_Producer_t *view = kafka_producer_KafkaProducer__as_Producer(producer);
    kafka_producer_Producer__set_callbacks_notify(view, locking_hook, NULL);
    pthread_mutex_lock(&hook_mutex);
    kafka_Bytes_t value = {(const uint8_t *)"v", 1};
    kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_new("t", &value);
    kafka_producer_Producer_send_cb(view, record, NULL, ignore_sent, NULL);
    kafka_producer_ProducerRecord_destroy(record);
    for (int i = 0; i < 1000 && atomic_load(&hook_calls) == 0; i++) {
        struct timespec pause = {0, 10 * 1000 * 1000};
        nanosleep(&pause, NULL);
    }
    if (atomic_load(&hook_calls) == 0) {
        _exit(3);
    }
    kafka_producer_KafkaProducer_destroy(producer);
}

/* `_destroy` while one of the caller's functions runs on a client thread
 * aborts at once rather than waiting for it (a deadlock here, where the hook
 * waits for a mutex the destroying thread holds). */
static void test_destroy_while_a_hook_runs_aborts(void) {
    assert_child_aborts(destroy_while_the_hook_runs);
}

/* The mock a delivery callback destroys from inside itself. */
static kafka_producer_MockProducer_t *destroyed_mock = NULL;

static void destroying_completion(void *self_, const kafka_producer_RecordMetadata_t *metadata,
                                  const kafka_common_Error_t *error, int64_t callback_id) {
    (void)self_;
    (void)metadata;
    (void)error;
    (void)callback_id;
    /* A callback the mock runs: the destroy is a type precondition. */
    kafka_producer_MockProducer_destroy(destroyed_mock);
}

/* Sends one record to an auto-completing mock with the destroying callback:
 * its completion is queued on the mock. The record's future is stored in
 * `*kept` when it is not NULL, else destroyed. */
static const kafka_producer_Producer_t *mock_with_a_destroying_callback_keeping(kafka_common_KafkaFuture_t **kept) {
    destroyed_mock = kafka_producer_MockProducer_with_auto_complete(1);
    const kafka_producer_Producer_t *view = kafka_producer_MockProducer__as_Producer(destroyed_mock);
    kafka_Bytes_t value = {(const uint8_t *)"v", 1};
    kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_new("t", &value);
    kafka_producer_Callback_t *callback = kafka_producer_Callback_new_async(NULL, destroying_completion);
    kafka_common_Error_t *err = NULL;
    kafka_common_KafkaFuture_t *future = kafka_producer_Producer_send_with_callback(view, record, callback, NULL, &err);
    if (err != NULL) {
        _exit(2);
    }
    if (kept != NULL) {
        *kept = future;
    } else {
        kafka_common_KafkaFuture_destroy(future);
    }
    kafka_producer_ProducerRecord_destroy(record);
    return view;
}

static const kafka_producer_Producer_t *mock_with_a_destroying_callback(void) {
    return mock_with_a_destroying_callback_keeping(NULL);
}

static void destroy_inside_a_callback_of_execute_callbacks(void) {
    const kafka_producer_Producer_t *view = mock_with_a_destroying_callback();
    kafka_producer_Producer__execute_callbacks(view);
}

/* `_destroy` from inside a callback `__execute_callbacks` runs on the same
 * client aborts: the client is inside one of its calls. */
static void test_destroy_inside_a_callback_of_execute_callbacks_aborts(void) {
    assert_child_aborts(destroy_inside_a_callback_of_execute_callbacks);
}

static void destroy_inside_a_callback_of_a_blocking_flush(void) {
    const kafka_producer_Producer_t *view = mock_with_a_destroying_callback();
    kafka_common_Error_t *err = NULL;
    kafka_producer_Producer_flush(view, NULL, &err);
}

/* The same from inside a callback a blocking `flush` runs on the calling
 * thread. */
static void test_destroy_inside_a_callback_of_a_blocking_flush_aborts(void) {
    assert_child_aborts(destroy_inside_a_callback_of_a_blocking_flush);
}

static void destroy_inside_a_callback_of_a_future_get(void) {
    kafka_common_KafkaFuture_t *future = NULL;
    mock_with_a_destroying_callback_keeping(&future);
    kafka_common_Error_t *err = NULL;
    kafka_common_KafkaFuture_get(future, NULL, &err);
}

/* The same from inside a callback a blocking `kafka_common_KafkaFuture_get` of
 * the record's future runs, although no call on the client is on the thread. */
static void test_destroy_inside_a_callback_of_a_future_get_aborts(void) {
    assert_child_aborts(destroy_inside_a_callback_of_a_future_get);
}

/* The other mock a callback destroys: another client may be destroyed from
 * inside a callback. */
static kafka_producer_MockProducer_t *other_mock = NULL;

static void destroying_other_completion(void *self_, const kafka_producer_RecordMetadata_t *metadata,
                                        const kafka_common_Error_t *error, int64_t callback_id) {
    (void)self_;
    (void)metadata;
    (void)error;
    (void)callback_id;
    kafka_producer_MockProducer_destroy(other_mock);
    other_mock = NULL;
}

/* A callback may destroy another client, and its own client is destroyed
 * once the drain returned. */
static void test_destroy_of_another_client_inside_a_callback_succeeds(void) {
    other_mock = kafka_producer_MockProducer_with_auto_complete(1);
    kafka_producer_MockProducer_t *mock = kafka_producer_MockProducer_with_auto_complete(1);
    const kafka_producer_Producer_t *view = kafka_producer_MockProducer__as_Producer(mock);
    kafka_Bytes_t value = {(const uint8_t *)"v", 1};
    kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_new("t", &value);
    kafka_producer_Callback_t *callback = kafka_producer_Callback_new_async(NULL, destroying_other_completion);
    kafka_common_Error_t *err = NULL;
    kafka_common_KafkaFuture_t *future = kafka_producer_Producer_send_with_callback(view, record, callback, NULL, &err);
    TEST_ASSERT_NULL(err);
    kafka_common_KafkaFuture_destroy(future);
    kafka_producer_ProducerRecord_destroy(record);
    TEST_ASSERT_EQUAL_INT32(1, kafka_producer_Producer__execute_callbacks(view));
    TEST_ASSERT_NULL(other_mock);
    kafka_producer_MockProducer_destroy(mock);
}

int main(void) {
    UNITY_BEGIN();
    RUN_TEST(test_null_handle_aborts);
    RUN_TEST(test_null_out_err_aborts);
    RUN_TEST(test_destroy_of_null_is_a_no_op);
    RUN_TEST(test_destroy_while_a_hook_runs_aborts);
    RUN_TEST(test_destroy_inside_a_callback_of_execute_callbacks_aborts);
    RUN_TEST(test_destroy_inside_a_callback_of_a_blocking_flush_aborts);
    RUN_TEST(test_destroy_inside_a_callback_of_a_future_get_aborts);
    RUN_TEST(test_destroy_of_another_client_inside_a_callback_succeeds);
    return UNITY_END();
}
