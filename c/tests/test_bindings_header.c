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

// C binding tests for confluent_kafka_bindings.h, the header for language
// bindings: every fallible function and every _cb function of
// confluent_kafka.h under its own name, and every other function f as its
// twin f_err, which takes a trailing kafka_common_Error_t **out_err for a
// caught panic and otherwise returns what f returns.
//
// This file includes the bindings header alone, as a binding does: the two
// headers declare the same types, so no translation unit includes both, and
// test_support.h (which includes confluent_kafka.h) is not used here.
#include <confluent_kafka_bindings.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "unity.h"
#include "test_filter.h"

/* The Consumer interface's assign(NULL) reports the IllegalArgumentException
 * of Java's AsyncKafkaConsumer.assign, whichever class is behind the view. */
#define ASSIGN_NULL_KIND kafka_common_Error_LOCAL_ILLEGAL_ARGUMENT
#define ASSIGN_NULL_MESSAGE "Topic partitions collection to assign to cannot be null"

void setUp(void) {}
void tearDown(void) {}

/* Fails with the message of `err` unless it is NULL. */
static void assert_ok(kafka_common_Error_t *err) {
    if (err == NULL) {
        return;
    }
    kafka_common_Error_t *message_err = NULL;
    const char *message = kafka_common_Error_message_err(err, &message_err);
    TEST_ASSERT_NULL(message_err);
    TEST_FAIL_MESSAGE(message);
}

/* An infallible function's twin returns the function's value and leaves
 * *out_err untouched; so does a constructor's, whose value is the new handle.
 * A void function's twin returns nothing. */
static void test_twin_returns_the_value_and_leaves_out_err_alone(void) {
    kafka_common_Error_t *err = NULL;
    kafka_common_Uuid_t *uuid = kafka_common_Uuid_new_err(1, 2, &err);
    assert_ok(err);
    TEST_ASSERT_NOT_NULL(uuid);
    TEST_ASSERT_EQUAL_INT64(1, kafka_common_Uuid_most_significant_bits_err(uuid, &err));
    assert_ok(err);
    TEST_ASSERT_EQUAL_INT64(2, kafka_common_Uuid_least_significant_bits_err(uuid, &err));
    assert_ok(err);
    char *text = kafka_common_Uuid_to_string_err(uuid, &err);
    assert_ok(err);
    TEST_ASSERT_EQUAL_STRING("AAAAAAAAAAEAAAAAAAAAAg", text);
    kafka_string_destroy_err(text, &err);
    assert_ok(err);
    kafka_common_Uuid_destroy_err(uuid, &err);
    assert_ok(err);
}

/* A fallible function is declared under its own name, with the same out_err:
 * here the LocalIllegalArgument of Java's `Uuid.fromString`, returned with
 * NULL as the failure value. */
static void test_fallible_function_keeps_its_name_and_its_errors(void) {
    kafka_common_Error_t *err = NULL;
    kafka_common_Uuid_t *uuid = kafka_common_Uuid_from_string("AAAA", &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(uuid);
    kafka_common_Error_t *read_err = NULL;
    TEST_ASSERT_EQUAL_INT(kafka_common_Error_LOCAL_ILLEGAL_ARGUMENT, kafka_common_Error__enum_err(err, &read_err));
    assert_ok(read_err);
    const char *message = kafka_common_Error_message_err(err, &read_err);
    assert_ok(read_err);
    TEST_ASSERT_EQUAL_STRING(
        "Input string `AAAA` decoded as 3 bytes, which is not equal to the expected 16 bytes of a "
        "base64-encoded UUID",
        message);
    kafka_common_Error_destroy_err(err, &read_err);
    assert_ok(read_err);

    /* The same function succeeds on a valid string, *out_err untouched. */
    err = NULL;
    uuid = kafka_common_Uuid_from_string("AAAAAAAAAAEAAAAAAAAAAg", &err);
    assert_ok(err);
    TEST_ASSERT_NOT_NULL(uuid);
    TEST_ASSERT_EQUAL_INT64(2, kafka_common_Uuid_least_significant_bits_err(uuid, &err));
    assert_ok(err);
    kafka_common_Uuid_destroy_err(uuid, &err);
    assert_ok(err);
}

/* A metrics view is iterated with the `_err` twins of kafka_Iterator_t, and
 * `next` past the end, Java's NoSuchElementException, is a caught panic
 * reported as an IllegalStateError. */
static void test_iterator_past_the_end_reports_an_illegal_state(void) {
    kafka_common_Error_t *err = NULL;
    kafka_common_metrics_Metrics_t *registry = kafka_common_metrics_Metrics_new_err(&err);
    assert_ok(err);
    kafka_common_metrics_MetricsView_t *view = kafka_common_metrics_Metrics_metrics_err(registry, &err);
    assert_ok(err);
    kafka_Iterator_t *it = kafka_common_metrics_MetricsView_iterator_err(view, &err);
    assert_ok(err);
    int count = 0;
    while (kafka_Iterator_has_next_err(it, &err)) {
        assert_ok(err);
        const kafka_Map_Entry_t *entry = kafka_Iterator_next_err(it, &err);
        assert_ok(err);
        const kafka_common_MetricName_t *name = kafka_Map_Entry_key_err(entry, &err);
        assert_ok(err);
        /* The registry's only metric is its built-in `count`. */
        TEST_ASSERT_EQUAL_STRING("count", kafka_common_MetricName_name_err(name, &err));
        assert_ok(err);
        TEST_ASSERT_NOT_NULL(kafka_Map_Entry_value_err(entry, &err));
        assert_ok(err);
        count++;
    }
    assert_ok(err);
    TEST_ASSERT_EQUAL_INT(1, count);
    TEST_ASSERT_NULL(kafka_Iterator_next_err(it, &err));
    TEST_ASSERT_NOT_NULL(err);
    kafka_common_Error_t *read_err = NULL;
    TEST_ASSERT_EQUAL_INT(kafka_common_Error_LOCAL_ILLEGAL_STATE, kafka_common_Error__enum_err(err, &read_err));
    assert_ok(read_err);
    const char *message = kafka_common_Error_message_err(err, &read_err);
    assert_ok(read_err);
    TEST_ASSERT_EQUAL_STRING(
        "Rust panic caught at the FFI boundary in kafka_Iterator_next_err: the iteration has no more elements",
        message);
    kafka_common_Error_destroy_err(err, &read_err);
    assert_ok(read_err);
    err = NULL;
    kafka_Iterator_destroy_err(it, &err);
    assert_ok(err);
    kafka_common_metrics_MetricsView_destroy_err(view, &err);
    assert_ok(err);
    kafka_common_metrics_Metrics_destroy_err(registry, &err);
    assert_ok(err);
}

/* Asserts `err` is the LocalNullPointerError a NULL mandatory argument
 * reports, with `message`, then frees it. */
static void assert_null_pointer(kafka_common_Error_t *err, const char *message) {
    TEST_ASSERT_NOT_NULL(err);
    kafka_common_Error_t *read_err = NULL;
    TEST_ASSERT_EQUAL_INT(kafka_common_Error_LOCAL_NULL_POINTER, kafka_common_Error__enum_err(err, &read_err));
    assert_ok(read_err);
    TEST_ASSERT_EQUAL_INT8(1, kafka_common_Error_is_local_null_pointer_error_err(err, &read_err));
    assert_ok(read_err);
    TEST_ASSERT_EQUAL_STRING(message, kafka_common_Error_message_err(err, &read_err));
    assert_ok(read_err);
    kafka_common_Error_destroy_err(err, &read_err);
    assert_ok(read_err);
}

/* A NULL mandatory string given to a fallible function is reported through
 * its out_err, as Java's NullPointerException: no crash, NULL returned. */
static void test_null_string_is_a_null_pointer_error(void) {
    kafka_common_Error_t *err = NULL;
    TEST_ASSERT_NULL(kafka_common_Uuid_from_string(NULL, &err));
    assert_null_pointer(err, "s must not be null");
}

/* A NULL handle given to a twin is reported through its out_err, the twin
 * returning its failure value. */
static void test_null_handle_is_a_null_pointer_error(void) {
    kafka_common_Error_t *err = NULL;
    TEST_ASSERT_NULL(kafka_common_TopicPartition_topic_err(NULL, &err));
    assert_null_pointer(err, "self_ must not be null");
}

static void on_assigned(kafka_common_Error_t *error, void *opaque) {
    kafka_common_Error_t **slot = (kafka_common_Error_t **)opaque;
    TEST_ASSERT_NULL(*slot);
    *slot = error;
}

/* Where Java checks the argument itself, its error and text come back: the
 * blocking form stores it in out_err and the _cb twin delivers it, once, to
 * its completion. */
static void test_null_list_reports_java_s_error(void) {
    kafka_common_Error_t *err = NULL;
    kafka_consumer_MockConsumer_t *mock = kafka_consumer_MockConsumer_new("earliest", &err);
    assert_ok(err);
    kafka_consumer_Consumer_t *consumer = kafka_consumer_MockConsumer__as_Consumer_err(mock, &err);
    assert_ok(err);

    kafka_consumer_Consumer_assign(consumer, NULL, NULL, &err);
    TEST_ASSERT_NOT_NULL(err);
    kafka_common_Error_t *read_err = NULL;
    int32_t kind = kafka_common_Error__enum_err(err, &read_err);
    assert_ok(read_err);
    char *blocking_message = strdup(kafka_common_Error_message_err(err, &read_err));
    assert_ok(read_err);
    kafka_common_Error_destroy_err(err, &read_err);
    assert_ok(read_err);
    err = NULL;
    TEST_ASSERT_EQUAL_INT(ASSIGN_NULL_KIND, kind);
    TEST_ASSERT_EQUAL_STRING(ASSIGN_NULL_MESSAGE, blocking_message);
    free(blocking_message);

    kafka_common_Error_t *delivered = NULL;
    kafka_consumer_Consumer_assign_cb(consumer, NULL, NULL, on_assigned, &delivered);
    for (int i = 0; i < 1000 && delivered == NULL; i++) {
        int32_t ran = kafka_consumer_Consumer__execute_callbacks_err(consumer, &err);
        assert_ok(err);
        TEST_ASSERT_TRUE(ran >= 0);
        if (delivered == NULL) {
            struct timespec pause = {0, 10 * 1000 * 1000};
            nanosleep(&pause, NULL);
        }
    }
    TEST_ASSERT_NOT_NULL(delivered);
    TEST_ASSERT_EQUAL_INT(ASSIGN_NULL_KIND, kafka_common_Error__enum_err(delivered, &read_err));
    assert_ok(read_err);
    TEST_ASSERT_EQUAL_STRING(ASSIGN_NULL_MESSAGE, kafka_common_Error_message_err(delivered, &read_err));
    assert_ok(read_err);
    kafka_common_Error_destroy_err(delivered, &read_err);
    assert_ok(read_err);
    /* Delivered once: nothing is left to run. */
    TEST_ASSERT_EQUAL_INT32(0, kafka_consumer_Consumer__execute_callbacks_err(consumer, &err));
    assert_ok(err);

    kafka_consumer_MockConsumer_destroy_err(mock, &err);
    assert_ok(err);
}

/* A NULL handle given to a _cb twin has no callback queue to use: its
 * completion runs on the calling thread, before the call returns, and
 * receives Java's NullPointerException, once. */
static void test_null_handle_in_a_cb_twin_completes_inline(void) {
    kafka_common_Error_t *err = NULL;
    kafka_List_t *partitions = kafka_List_new_err(&err);
    assert_ok(err);
    kafka_common_Error_t *delivered = NULL;
    kafka_consumer_Consumer_assign_cb(NULL, partitions, NULL, on_assigned, &delivered);
    assert_null_pointer(delivered, "self_ must not be null");
    kafka_List_destroy_err(partitions, &err);
    assert_ok(err);
}

static void on_sent(kafka_common_KafkaFuture_t *value, kafka_common_Error_t *error, void *opaque) {
    TEST_ASSERT_NULL(value);
    on_assigned(error, opaque);
}

/* The same for a `kafka_producer_KafkaProducer_*_cb` export, a `void` one and
 * `send_cb`, which also reports a value. */
static void test_null_producer_handle_in_a_cb_export_completes_inline(void) {
    kafka_common_Error_t *delivered = NULL;
    kafka_producer_KafkaProducer_init_transactions_cb(NULL, NULL, on_assigned, &delivered);
    assert_null_pointer(delivered, "self_ must not be null");
    delivered = NULL;
    kafka_producer_KafkaProducer_send_cb(NULL, NULL, NULL, NULL, on_sent, &delivered);
    assert_null_pointer(delivered, "self_ must not be null");
}

static void on_closed(void *opaque) {
    atomic_fetch_add((atomic_int *)opaque, 1);
}

/* A NULL map given to a MockAdminClient.Builder map setter panics with
 * Java's NullPointerException, which Java's MockAdminClient constructor
 * throws in build() when it copies the null map. */
static void test_null_map_in_a_mock_admin_builder_setter_is_a_null_pointer_error(void) {
    kafka_common_Error_t *err = NULL;
    kafka_admin_MockAdminClient_Builder_t *builder = kafka_admin_MockAdminClient_create_err(&err);
    assert_ok(err);
    kafka_admin_MockAdminClient_Builder_set_feature_levels_err(builder, NULL, &err);
    assert_null_pointer(err, "feature_levels must not be null");
    err = NULL;
    kafka_admin_MockAdminClient_Builder_set_min_supported_feature_levels_err(builder, NULL, &err);
    assert_null_pointer(err, "min_supported_feature_levels must not be null");
    err = NULL;
    kafka_admin_MockAdminClient_Builder_set_max_supported_feature_levels_err(builder, NULL, &err);
    assert_null_pointer(err, "max_supported_feature_levels must not be null");
    err = NULL;
    kafka_admin_MockAdminClient_Builder_set_default_group_configs_err(builder, NULL, &err);
    assert_null_pointer(err, "default_group_configs must not be null");
    err = NULL;
    kafka_admin_MockAdminClient_Builder_destroy_err(builder, &err);
    assert_ok(err);
}

/* A `_cb` function is declared under its own name and keeps its completion as
 * the channel: queued on the client's callback queue, run exactly once by
 * `__execute_callbacks_err`, which reports how many it ran. */
static void test_cb_function_completes_through_the_callback_queue(void) {
    kafka_common_Error_t *err = NULL;
    kafka_admin_MockAdminClient_Builder_t *builder = kafka_admin_MockAdminClient_create_err(&err);
    assert_ok(err);
    kafka_admin_MockAdminClient_t *mock = kafka_admin_MockAdminClient_Builder_build(builder, &err);
    assert_ok(err);
    kafka_admin_MockAdminClient_Builder_destroy_err(builder, &err);
    assert_ok(err);
    TEST_ASSERT_NOT_NULL(mock);
    const kafka_admin_Admin_t *admin = kafka_admin_MockAdminClient__as_Admin_err(mock, &err);
    assert_ok(err);
    TEST_ASSERT_NOT_NULL(admin);

    atomic_int fired = 0;
    kafka_admin_Admin_close_cb(admin, NULL, on_closed, &fired);
    int32_t executed = 0;
    /* The completion is queued from a Rust task: poll for up to 10 s. */
    for (int i = 0; i < 1000 && atomic_load(&fired) == 0; i++) {
        int32_t ran = kafka_admin_Admin__execute_callbacks_err(admin, &err);
        assert_ok(err);
        TEST_ASSERT_TRUE(ran >= 0);
        executed += ran;
        if (atomic_load(&fired) == 0) {
            struct timespec pause = {0, 10 * 1000 * 1000};
            nanosleep(&pause, NULL);
        }
    }
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&fired));
    TEST_ASSERT_EQUAL_INT32(1, executed);
    /* Nothing is left to run, and the completion does not fire again. */
    TEST_ASSERT_EQUAL_INT32(0, kafka_admin_Admin__execute_callbacks_err(admin, &err));
    assert_ok(err);

    kafka_admin_MockAdminClient_destroy_err(mock, &err);
    assert_ok(err);
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&fired));
}

/* What a close completion that destroys its own client saw. */
typedef struct {
    kafka_admin_MockAdminClient_t *mock;
    kafka_common_Error_t *refusal; /* owned */
    atomic_int fired;
} destroying_close_t;

static void destroying_on_closed(void *opaque) {
    destroying_close_t *state = (destroying_close_t *)opaque;
    kafka_admin_MockAdminClient_destroy_err(state->mock, &state->refusal);
    atomic_fetch_add(&state->fired, 1);
}

/* A completion `__execute_callbacks_err` runs may not destroy its client:
 * the destroy's twin reports a LOCAL_ILLEGAL_STATE, the handle stays valid,
 * and the client is destroyed once the drain returned. */
static void test_destroy_inside_a_callback_of_its_client_is_refused(void) {
    kafka_common_Error_t *err = NULL;
    kafka_admin_MockAdminClient_Builder_t *builder = kafka_admin_MockAdminClient_create_err(&err);
    assert_ok(err);
    destroying_close_t state = {kafka_admin_MockAdminClient_Builder_build(builder, &err), NULL, 0};
    assert_ok(err);
    kafka_admin_MockAdminClient_Builder_destroy_err(builder, &err);
    assert_ok(err);
    const kafka_admin_Admin_t *admin = kafka_admin_MockAdminClient__as_Admin_err(state.mock, &err);
    assert_ok(err);
    kafka_admin_Admin_close_cb(admin, NULL, destroying_on_closed, &state);
    for (int i = 0; i < 1000 && atomic_load(&state.fired) == 0; i++) {
        kafka_admin_Admin__execute_callbacks_err(admin, &err);
        assert_ok(err);
        if (atomic_load(&state.fired) == 0) {
            struct timespec pause = {0, 10 * 1000 * 1000};
            nanosleep(&pause, NULL);
        }
    }
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&state.fired));
    TEST_ASSERT_NOT_NULL_MESSAGE(state.refusal, "the destroy inside the callback is refused");
    kafka_common_Error_t *read_err = NULL;
    TEST_ASSERT_EQUAL_INT(kafka_common_Error_LOCAL_ILLEGAL_STATE, kafka_common_Error__enum_err(state.refusal, &read_err));
    assert_ok(read_err);
    const char *message = kafka_common_Error_message_err(state.refusal, &read_err);
    assert_ok(read_err);
    TEST_ASSERT_NOT_NULL(strstr(message, "kafka_admin_MockAdminClient_destroy called from inside "
                                         "kafka_admin_Admin__execute_callbacks_err on the same client"));
    kafka_common_Error_destroy_err(state.refusal, &read_err);
    assert_ok(read_err);
    /* The handle stays valid. */
    TEST_ASSERT_EQUAL_INT32(0, kafka_admin_Admin__execute_callbacks_err(admin, &err));
    assert_ok(err);
    kafka_admin_MockAdminClient_destroy_err(state.mock, &err);
    assert_ok(err);
}

/* What a delivery callback that destroys its own producer saw. */
typedef struct {
    kafka_producer_MockProducer_t *mock;
    const kafka_producer_Producer_t *view;
    kafka_common_Error_t *refusal; /* owned */
    atomic_int fired;
} destroying_delivery_t;

static void destroying_delivery(void *self_, const kafka_producer_RecordMetadata_t *metadata,
                                const kafka_common_Error_t *error, const kafka_CancellationToken_t *cancellation_token,
                                int64_t callback_id) {
    (void)metadata;
    (void)error;
    (void)cancellation_token;
    destroying_delivery_t *state = (destroying_delivery_t *)self_;
    kafka_producer_MockProducer_destroy_err(state->mock, &state->refusal);
    atomic_fetch_add(&state->fired, 1);
    /* The handle stayed valid: the callback still reports. */
    kafka_common_Error_t *err = NULL;
    kafka_producer_Producer__set_callback_result_err(state->view, callback_id, NULL, NULL, &err);
    assert_ok(err);
}

/* A callback that a blocking `kafka_common_KafkaFuture_get` of its record's
 * future runs may not destroy its client either, although no call on the
 * client is on the thread: the destroy's twin reports a LOCAL_ILLEGAL_STATE,
 * the callback reports, the get returns the record's metadata, and the
 * client is destroyed once the get returned. */
static void test_destroy_inside_a_callback_of_a_future_get_is_refused(void) {
    kafka_common_Error_t *err = NULL;
    destroying_delivery_t state = {kafka_producer_MockProducer_with_auto_complete_err(1, &err), NULL, NULL, 0};
    assert_ok(err);
    state.view = kafka_producer_MockProducer__as_Producer_err(state.mock, &err);
    assert_ok(err);
    kafka_Bytes_t value = {(const uint8_t *)"v", 1};
    kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_new_err("t", &value, &err);
    assert_ok(err);
    kafka_producer_Callback_t *callback = kafka_producer_Callback_new_err(&state, destroying_delivery, &err);
    assert_ok(err);
    kafka_common_KafkaFuture_t *future =
        kafka_producer_Producer_send_with_callback(state.view, record, callback, NULL, &err);
    assert_ok(err);
    kafka_producer_ProducerRecord_destroy_err(record, &err);
    assert_ok(err);
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&state.fired));

    void *metadata = kafka_common_KafkaFuture_get(future, NULL, &err);
    assert_ok(err);
    TEST_ASSERT_NOT_NULL_MESSAGE(metadata, "the get returns the record's metadata");
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&state.fired));
    TEST_ASSERT_NOT_NULL_MESSAGE(state.refusal, "the destroy inside the callback is refused");
    kafka_common_Error_t *read_err = NULL;
    TEST_ASSERT_EQUAL_INT(kafka_common_Error_LOCAL_ILLEGAL_STATE, kafka_common_Error__enum_err(state.refusal, &read_err));
    assert_ok(read_err);
    const char *message = kafka_common_Error_message_err(state.refusal, &read_err);
    assert_ok(read_err);
    TEST_ASSERT_NOT_NULL(strstr(message, "kafka_producer_MockProducer_destroy called from inside one of the "
                                         "client's callbacks"));
    kafka_common_Error_destroy_err(state.refusal, &read_err);
    assert_ok(read_err);
    /* The handle stays valid, and nothing is left to report. */
    TEST_ASSERT_EQUAL_INT32(0, kafka_producer_Producer__pending_callbacks_err(state.view, &err));
    assert_ok(err);
    kafka_common_KafkaFuture_destroy_err(future, &err);
    assert_ok(err);
    kafka_producer_MockProducer_destroy_err(state.mock, &err);
    assert_ok(err);
}

int main(void) {
    UNITY_BEGIN();
    RUN_TEST(test_twin_returns_the_value_and_leaves_out_err_alone);
    RUN_TEST(test_fallible_function_keeps_its_name_and_its_errors);
    RUN_TEST(test_cb_function_completes_through_the_callback_queue);
    RUN_TEST(test_iterator_past_the_end_reports_an_illegal_state);
    RUN_TEST(test_null_string_is_a_null_pointer_error);
    RUN_TEST(test_null_handle_is_a_null_pointer_error);
    RUN_TEST(test_null_list_reports_java_s_error);
    RUN_TEST(test_null_handle_in_a_cb_twin_completes_inline);
    RUN_TEST(test_null_producer_handle_in_a_cb_export_completes_inline);
    RUN_TEST(test_null_map_in_a_mock_admin_builder_setter_is_a_null_pointer_error);
    RUN_TEST(test_destroy_inside_a_callback_of_its_client_is_refused);
    RUN_TEST(test_destroy_inside_a_callback_of_a_future_get_is_refused);
    return UNITY_END();
}
