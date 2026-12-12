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

#include <confluent_kafka.h>
#include <string.h>
#include <stdint.h>
#include <inttypes.h>
#include <stdatomic.h>
#include <time.h>
#include <pthread.h>
#include "unity.h"
#include "test_filter.h"
#include "test_support.h"

/* Runs `call`, a fallible call whose `out_err` argument is `&err`, with `err`
 * a fresh NULL slot, and fails the test with its message if the call stored
 * an error there. A value the call returns is assigned inside `call`
 * (`ASSERT_OK(future = kafka_producer_Producer_send(p, r, NULL, &err))`). */
#define ASSERT_OK(call)                       \
    do {                                      \
        kafka_common_Error_t *err = NULL;     \
        call;                                 \
        assert_ok(err, #call);                \
    } while (0)

void setUp(void) {}
void tearDown(void) {}

// ---------------------------------------------------------------------------
// Fixtures
//
// The mock is a `kafka_producer_MockProducer_t`; the `Producer` interface is
// reached through the borrowed `__as_Producer` view, which stays valid until
// the mock is destroyed (CLAUDE.md §4, "Traits"). The mock has no
// serializers, so a record's key and value are opaque `void *`s it never
// reads; the tests pass `kafka_Bytes_t` views the way a serializer-less
// KafkaProducer would.
//
// No callback ever runs on a Rust thread: `_cb` completions and delivery
// callbacks are queued on the producer's callback vector and run on the
// thread that calls `kafka_producer_Producer__execute_callbacks`
// (`callback_pump_t`, test_support.h).
// ---------------------------------------------------------------------------

typedef struct {
    kafka_producer_MockProducer_t *mock;
    const kafka_producer_Producer_t *producer;
    callback_pump_t pump;
} fixture_t;

/* `completeNext()` for a record whose callback does not fail: the call
 * stores no error. Returns whether there was a call to complete. */
static int8_t complete_next(const kafka_producer_MockProducer_t *mock) {
    int8_t completed = 0;
    ASSERT_OK(completed = kafka_producer_MockProducer_complete_next(mock, &err));
    return completed;
}

/* `errorNext(error)` for a record whose callback does not fail; the mock
 * takes `error` over, and `NULL` completes the record successfully. */
static int8_t error_next(const kafka_producer_MockProducer_t *mock, kafka_common_Error_t *error) {
    int8_t completed = 0;
    ASSERT_OK(completed = kafka_producer_MockProducer_error_next(mock, error, &err));
    return completed;
}

static void fixture_init(fixture_t *f, int8_t auto_complete) {
    f->mock = kafka_producer_MockProducer_with_auto_complete(auto_complete);
    TEST_ASSERT_NOT_NULL(f->mock);
    f->producer = kafka_producer_MockProducer__as_Producer(f->mock);
    TEST_ASSERT_NOT_NULL(f->producer);
    callback_pump_install(&f->pump, f->producer);
}

/* Destroys the mock as a binding does (`callback_pump_destroy_client`,
 * test_support.h): a notify hook may still run on a Rust thread after the
 * callbacks it announced ran here, and a destroy while it runs is refused,
 * as one with callbacks still owed is; every callback runs here first. */
static void fixture_destroy(fixture_t *f) {
    TEST_ASSERT_TRUE(callback_pump_destroy_client(&f->pump, f->mock, destroy_err_mock_producer));
    callback_pump_destroy(&f->pump);
}

/* Destroys the mock with callbacks queued on purpose, which the `_destroy`
 * drops, once the notify hook call that announced them has returned
 * (`client_owes_callbacks_only`, test_support.h). */
static void fixture_destroy_owing(fixture_t *f) {
    TEST_ASSERT_TRUE(client_owes_callbacks_only(f->mock, destroy_err_mock_producer));
    kafka_producer_MockProducer_destroy(f->mock);
    callback_pump_destroy(&f->pump);
}

static const uint8_t KEY_BYTES[] = "my-key";
static const uint8_t VALUE_BYTES[] = "my-value";
static const kafka_Bytes_t KEY = { KEY_BYTES, (int32_t)sizeof(KEY_BYTES) - 1 };
static const kafka_Bytes_t VALUE = { VALUE_BYTES, (int32_t)sizeof(VALUE_BYTES) - 1 };

/* A record with an optional partition (`-1` for none); owned by the caller. */
static kafka_producer_ProducerRecord_t *make_record(const char *topic, int32_t partition,
                                                     const void *key, const void *value) {
    kafka_producer_ProducerRecord_t *record = NULL;
    kafka_common_Error_t *err = NULL;
    record = kafka_producer_ProducerRecord_with_partition_key(
        topic, partition, key, value, &err);
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_NOT_NULL(record);
    return record;
}

/* `MockProducer.history().size()`. */
static int32_t history_count(kafka_producer_MockProducer_t *mock) {
    kafka_List_t *history = kafka_producer_MockProducer_history(mock);
    TEST_ASSERT_NOT_NULL(history);
    int32_t count = kafka_List_size(history);
    kafka_List_destroy(history);
    return count;
}

/* Sends one record, asserting success; the caller owns the future. */
static kafka_common_KafkaFuture_t *send_record(const kafka_producer_Producer_t *producer,
                                               const char *topic, int32_t partition,
                                               const void *key, const void *value) {
    kafka_producer_ProducerRecord_t *record = make_record(topic, partition, key, value);
    kafka_common_KafkaFuture_t *future = NULL;
    kafka_common_Error_t *err = NULL;
    future = kafka_producer_Producer_send(producer, record, NULL, &err);
    kafka_producer_ProducerRecord_destroy(record);
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_NOT_NULL(future);
    return future;
}

/* Sends one minimal record and frees its future. */
static void send_one(const kafka_producer_Producer_t *producer, const char *topic) {
    kafka_common_KafkaFuture_destroy(send_record(producer, topic, -1, NULL, &VALUE));
}

/* `KafkaFuture.get()` on a succeeded future: the metadata is BORROWED from
 * the future and stays valid until the future is destroyed. */
static const kafka_producer_RecordMetadata_t *get_metadata(const kafka_common_KafkaFuture_t *future) {
    void *value = NULL;
    kafka_common_Error_t *err = NULL;
    value = kafka_common_KafkaFuture_get(future, NULL, &err);
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_NOT_NULL(value);
    return (const kafka_producer_RecordMetadata_t *)value;
}

/* `KafkaFuture.get()` on a failed future: the owned error. */
static kafka_common_Error_t *get_error(const kafka_common_KafkaFuture_t *future) {
    void *value = NULL;
    kafka_common_Error_t *err = NULL;
    value = kafka_common_KafkaFuture_get(future, NULL, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(value);
    return err;
}

/* True if `err` is the transaction-control guard rejection rather than an
 * ordinary state error: the guard is `LocalConcurrentModification`, a class of
 * its own, so both the code and the message identify it. */
static int is_txn_guard_error(const kafka_common_Error_t *err) {
    if (err == NULL) {
        return 0;
    }
    const char *msg = kafka_common_Error_message(err);
    return kafka_common_Error__enum(err) == kafka_common_Error_LOCAL_CONCURRENT_MODIFICATION
        || (msg != NULL && strstr(msg, "not safe for concurrent access") != NULL);
}

/* Asserts `err` is a real failure with exactly `expected_message`, not the
 * guard rejection, then frees it. */
static void assert_error_message(kafka_common_Error_t *err, const char *expected_message) {
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_FALSE(is_txn_guard_error(err));
    const char *msg = kafka_common_Error_message(err);
    TEST_ASSERT_NOT_NULL(msg);
    TEST_ASSERT_EQUAL_STRING(expected_message, msg);
    kafka_common_Error_destroy(err);
}

/* Runs `call`, a fallible call whose `out_err` argument is `&err` (a fresh
 * NULL slot), and asserts it stored exactly `expected_message`
 * (`assert_error_message`). */
#define ASSERT_ERROR_MESSAGE(call, expected_message)      \
    do {                                                  \
        kafka_common_Error_t *err = NULL;                 \
        call;                                             \
        assert_error_message(err, expected_message);      \
    } while (0)

// ---------------------------------------------------------------------------
// Callback captures
// ---------------------------------------------------------------------------

/* What a `kafka_producer_Callback_t` (Java's delivery `Callback`) saw. Both
 * arguments are borrowed for the call. The callback reports that it finished
 * through `producer`'s `__set_callback_result`, at its end unless `defer` is
 * set, in which case the test reports `callback_id` itself. */
typedef struct {
    const kafka_producer_Producer_t *producer;
    int defer;
    int64_t callback_id;
    atomic_int fired;
    int had_metadata;
    int64_t offset;
    int32_t partition;
    char topic[256];
    int had_error;
    int32_t error_code;
    pthread_t thread_id;  /* the thread the callback ran on */
} record_result_t;

static void on_completion(void *self_, const kafka_producer_RecordMetadata_t *metadata,
                          const kafka_common_Error_t *error, int64_t callback_id) {
    record_result_t *r = (record_result_t *)self_;
    r->callback_id = callback_id;
    if (metadata != NULL) {
        r->had_metadata = 1;
        r->offset = kafka_producer_RecordMetadata_offset(metadata);
        r->partition = kafka_producer_RecordMetadata_partition(metadata);
        const char *t = kafka_producer_RecordMetadata_topic(metadata);
        if (t != NULL) {
            strncpy(r->topic, t, sizeof(r->topic) - 1);
        }
    }
    if (error != NULL) {
        r->had_error = 1;
        r->error_code = kafka_common_Error__enum(error);
    }
    r->thread_id = pthread_self();
    atomic_fetch_add(&r->fired, 1);
    if (!r->defer) {
        kafka_producer_Producer__set_callback_result(r->producer, callback_id, NULL, NULL);
    }
}

/* What a `send_cb` completion delivered: the owned future (kept for the test
 * to inspect and destroy) or the owned error (read and freed here). */
typedef struct {
    atomic_int fired;
    kafka_common_KafkaFuture_t *future;
    int had_error;
    int32_t error_code;
    char message[256];
    pthread_t thread_id;
} send_result_t;

static void on_send(kafka_common_KafkaFuture_t *value, kafka_common_Error_t *error, void *opaque) {
    send_result_t *r = (send_result_t *)opaque;
    r->future = value;
    if (error != NULL) {
        r->had_error = 1;
        r->error_code = kafka_common_Error__enum(error);
        const char *msg = kafka_common_Error_message(error);
        if (msg != NULL) {
            strncpy(r->message, msg, sizeof(r->message) - 1);
        }
        kafka_common_Error_destroy(error);
    }
    r->thread_id = pthread_self();
    atomic_fetch_add(&r->fired, 1);
}

/* What a `void` operation's `_cb` completion delivered. */
typedef struct {
    atomic_int fired;
    int had_error;
    int was_guard_error;
    int32_t error_code;
    char message[256];
    pthread_t thread_id;
} op_result_t;

static void on_operation(kafka_common_Error_t *error, void *opaque) {
    op_result_t *r = (op_result_t *)opaque;
    if (error != NULL) {
        r->had_error = 1;
        r->was_guard_error = is_txn_guard_error(error);
        r->error_code = kafka_common_Error__enum(error);
        const char *msg = kafka_common_Error_message(error);
        if (msg != NULL) {
            strncpy(r->message, msg, sizeof(r->message) - 1);
        }
        kafka_common_Error_destroy(error);
    }
    r->thread_id = pthread_self();
    atomic_fetch_add(&r->fired, 1);
}

/* What `KafkaFuture_get_cb` delivered: the value is borrowed from the future. */
typedef struct {
    atomic_int fired;
    int had_value;
    int32_t partition;
    char topic[256];
    int had_error;
} get_result_t;

static void on_get(void *value, kafka_common_Error_t *error, void *opaque) {
    get_result_t *r = (get_result_t *)opaque;
    if (value != NULL) {
        const kafka_producer_RecordMetadata_t *metadata = (const kafka_producer_RecordMetadata_t *)value;
        r->had_value = 1;
        r->partition = kafka_producer_RecordMetadata_partition(metadata);
        strncpy(r->topic, kafka_producer_RecordMetadata_topic(metadata), sizeof(r->topic) - 1);
    }
    if (error != NULL) {
        r->had_error = 1;
        kafka_common_Error_destroy(error);
    }
    atomic_fetch_add(&r->fired, 1);
}

/* Queues a `send_cb` of a minimal record on `topic`; the record handle is
 * destroyed right away (the FFI copies it), the bytes are static. */
static void send_cb_one(const kafka_producer_Producer_t *producer, const char *topic,
                        int32_t partition, send_result_t *result) {
    kafka_producer_ProducerRecord_t *record = make_record(topic, partition, NULL, &VALUE);
    kafka_producer_Producer_send_cb(producer, record, NULL, on_send, result);
    kafka_producer_ProducerRecord_destroy(record);
}

// ---------------------------------------------------------------------------
// Lifecycle tests
// ---------------------------------------------------------------------------

void test_create_and_destroy(void) {
    kafka_producer_MockProducer_t *mock = kafka_producer_MockProducer_with_auto_complete(1);
    TEST_ASSERT_NOT_NULL(mock);
    TEST_ASSERT_NOT_NULL(kafka_producer_MockProducer__as_Producer(mock));
    kafka_producer_MockProducer_destroy(mock);
}

void test_destroy_null(void) {
    kafka_producer_MockProducer_destroy(NULL);
}

// ---------------------------------------------------------------------------
// Send tests
// ---------------------------------------------------------------------------

void test_send_with_key_and_value(void) {
    fixture_t f;
    fixture_init(&f, 1);

    kafka_common_KafkaFuture_t *future = send_record(f.producer, "test-topic", 2, &KEY, &VALUE);
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));

    const kafka_producer_RecordMetadata_t *metadata = get_metadata(future);
    TEST_ASSERT_TRUE(kafka_producer_RecordMetadata_has_offset(metadata));
    TEST_ASSERT_EQUAL_INT64(0, kafka_producer_RecordMetadata_offset(metadata));
    TEST_ASSERT_EQUAL_INT32(2, kafka_producer_RecordMetadata_partition(metadata));
    TEST_ASSERT_EQUAL_STRING("test-topic", kafka_producer_RecordMetadata_topic(metadata));
    /* MockProducer always returns NO_TIMESTAMP (-1). */
    TEST_ASSERT_FALSE(kafka_producer_RecordMetadata_has_timestamp(metadata));
    TEST_ASSERT_EQUAL_INT64(-1, kafka_producer_RecordMetadata_timestamp(metadata));

    /* The history holds the record as sent. */
    kafka_List_t *history = kafka_producer_MockProducer_history(f.mock);
    TEST_ASSERT_EQUAL_INT32(1, kafka_List_size(history));
    const kafka_producer_ProducerRecord_t *sent = kafka_List_get(history, 0);
    TEST_ASSERT_EQUAL_STRING("test-topic", kafka_producer_ProducerRecord_topic(sent));
    TEST_ASSERT_EQUAL_INT32(2, kafka_producer_ProducerRecord_partition(sent));
    TEST_ASSERT_EQUAL_PTR(&KEY, kafka_producer_ProducerRecord_key(sent));
    TEST_ASSERT_EQUAL_PTR(&VALUE, kafka_producer_ProducerRecord_value(sent));
    kafka_List_destroy(history);

    /* The metadata is borrowed from the future: destroying the future frees it. */
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_send_null_key(void) {
    fixture_t f;
    fixture_init(&f, 1);

    kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_new("topic", &VALUE);
    TEST_ASSERT_NULL(kafka_producer_ProducerRecord_key(record));
    kafka_common_KafkaFuture_t *future = NULL;
    ASSERT_OK(future = kafka_producer_Producer_send(f.producer, record, NULL, &err));
    TEST_ASSERT_NOT_NULL(future);
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));

    kafka_producer_ProducerRecord_destroy(record);
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_send_null_value(void) {
    fixture_t f;
    fixture_init(&f, 1);

    kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_with_key("topic", &KEY, NULL);
    TEST_ASSERT_NULL(kafka_producer_ProducerRecord_value(record));
    kafka_common_KafkaFuture_t *future = NULL;
    ASSERT_OK(future = kafka_producer_Producer_send(f.producer, record, NULL, &err));
    TEST_ASSERT_NOT_NULL(future);

    kafka_producer_ProducerRecord_destroy(record);
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Multiple sends (incrementing offsets)
// ---------------------------------------------------------------------------

void test_multiple_sends_incrementing_offsets(void) {
    fixture_t f;
    fixture_init(&f, 1);

    for (int i = 0; i < 3; i++) {
        kafka_common_KafkaFuture_t *future = send_record(f.producer, "topic", 0, NULL, NULL);
        const kafka_producer_RecordMetadata_t *metadata = get_metadata(future);
        TEST_ASSERT_EQUAL_INT64((int64_t)i, kafka_producer_RecordMetadata_offset(metadata));
        kafka_common_KafkaFuture_destroy(future);
    }

    TEST_ASSERT_EQUAL_INT32(3, history_count(f.mock));
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Manual complete mode
// ---------------------------------------------------------------------------

void test_manual_complete(void) {
    fixture_t f;
    fixture_init(&f, 0);

    kafka_common_KafkaFuture_t *first = send_record(f.producer, "topic", -1, NULL, NULL);
    kafka_common_KafkaFuture_t *second = send_record(f.producer, "topic", -1, NULL, NULL);
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(first));
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(second));

    /* Complete the earliest one. */
    TEST_ASSERT_TRUE(complete_next(f.mock));
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(first));
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(second));

    const kafka_producer_RecordMetadata_t *metadata = get_metadata(first);
    TEST_ASSERT_EQUAL_INT64(0, kafka_producer_RecordMetadata_offset(metadata));

    /* As in Java, `errorNext(null)` completes the next send successfully. */
    TEST_ASSERT_TRUE(error_next(f.mock, NULL));
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(second));
    metadata = get_metadata(second);
    TEST_ASSERT_EQUAL_INT64(1, kafka_producer_RecordMetadata_offset(metadata));

    kafka_common_KafkaFuture_destroy(first);
    kafka_common_KafkaFuture_destroy(second);
    fixture_destroy(&f);
}

void test_manual_error(void) {
    fixture_t f;
    fixture_init(&f, 0);

    kafka_common_KafkaFuture_t *future = send_record(f.producer, "topic", -1, NULL, NULL);

    /* Fail it with an error the mock takes ownership of. */
    TEST_ASSERT_TRUE(error_next(
        f.mock, kafka_common_Error_timeout("test error")));
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));

    kafka_common_Error_t *err = get_error(future);
    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_REQUEST_TIMED_OUT, kafka_common_Error__enum(err));
    TEST_ASSERT_EQUAL_STRING("test error", kafka_common_Error_message(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_timeout_error(err));

    kafka_common_Error_destroy(err);
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_complete_next_no_pending(void) {
    fixture_t f;
    fixture_init(&f, 0);
    TEST_ASSERT_FALSE(complete_next(f.mock));
    TEST_ASSERT_FALSE(error_next(f.mock, NULL));
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Several records in a row (the former `send_batch`: one `send` per record)
// ---------------------------------------------------------------------------

void test_send_batch(void) {
    fixture_t f;
    fixture_init(&f, 1);

    kafka_producer_ProducerRecord_t *records[2] = {
        make_record("topic1", -1, &KEY, &VALUE),
        make_record("topic2", 1, NULL, NULL),
    };
    kafka_common_KafkaFuture_t *futures[2] = { NULL, NULL };

    for (int i = 0; i < 2; i++) {
        ASSERT_OK(futures[i] = kafka_producer_Producer_send(f.producer, records[i], NULL, &err));
        TEST_ASSERT_NOT_NULL(futures[i]);
        TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(futures[i]));
    }
    TEST_ASSERT_EQUAL_INT32(1, kafka_producer_RecordMetadata_partition(get_metadata(futures[1])));
    TEST_ASSERT_EQUAL_INT32(2, history_count(f.mock));

    for (int i = 0; i < 2; i++) {
        kafka_common_KafkaFuture_destroy(futures[i]);
        kafka_producer_ProducerRecord_destroy(records[i]);
    }
    fixture_destroy(&f);
}

void test_send_batch_partial_failure(void) {
    /* The record in the middle cannot be built: a `ProducerRecord` without a
     * topic is rejected by `ProducerRecordOptionsBuilder_build` (a NULL topic
     * to the constructors is a precondition, CLAUDE.md §4). The records around
     * it are unaffected. */
    fixture_t f;
    fixture_init(&f, 1);

    kafka_common_KafkaFuture_t *first = send_record(f.producer, "topic1", -1, NULL, NULL);

    kafka_producer_ProducerRecordOptionsBuilder_t *builder = kafka_producer_ProducerRecordOptionsBuilder_new();
    kafka_producer_ProducerRecordOptionsBuilder_set_value(builder, &VALUE);
    kafka_producer_ProducerRecordOptions_t *options = NULL;
    kafka_common_Error_t *err = NULL;
    options = kafka_producer_ProducerRecordOptionsBuilder_build(builder, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(options);
    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_LOCAL_ILLEGAL_ARGUMENT, kafka_common_Error__enum(err));
    TEST_ASSERT_EQUAL_STRING("ProducerRecordOptionsBuilder::build: mandatory parameter `topic` was not set",
                             kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);
    kafka_producer_ProducerRecordOptionsBuilder_destroy(builder);

    kafka_common_KafkaFuture_t *third = send_record(f.producer, "topic3", -1, NULL, NULL);

    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(first));
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(third));
    TEST_ASSERT_EQUAL_INT32(2, history_count(f.mock));

    kafka_common_KafkaFuture_destroy(first);
    kafka_common_KafkaFuture_destroy(third);
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Close then send
// ---------------------------------------------------------------------------

void test_close_then_send(void) {
    fixture_t f;
    fixture_init(&f, 1);

    ASSERT_OK(kafka_producer_Producer_close(f.producer, NULL, &err));
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_closed(f.mock));

    kafka_producer_ProducerRecord_t *record = make_record("topic", -1, NULL, NULL);
    kafka_common_KafkaFuture_t *future = NULL;
    kafka_common_Error_t *err = NULL;
    future = kafka_producer_Producer_send(f.producer, record, NULL, &err);
    /* `MockProducer::send` on a closed producer returns
       `Error::local_illegal_state("MockProducer is already closed.")`, stored
       in `err`, and the call returns NULL, the failure value. */
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_LOCAL_ILLEGAL_STATE, kafka_common_Error__enum(err));
    TEST_ASSERT_EQUAL_STRING("MockProducer is already closed.", kafka_common_Error_message(err));
    TEST_ASSERT_NULL(future);

    kafka_common_Error_destroy(err);
    kafka_producer_ProducerRecord_destroy(record);
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Send-path correctness (B1/B2/B3)
//
// `send_cb` tries the producer on the calling thread first and fires `cb`
// inside the call for a record the producer takes or refuses at once; only a
// record the producer would have to wait for goes to the FIFO submission
// task, which flush, close and the transaction-control operations drain
// first. The mock never waits, so here every record is taken at once; the
// queued path is test_kafka_producer.c's and the Rust unit tests'. These
// exercise the callback obligation on a send's error, the ordering against
// the control operations, and destroy racing a send.
// ---------------------------------------------------------------------------

void test_send_async_on_closed_producer_fires_callback(void) {
    /* B1: the producer's `send` returns Err (closed) without any delivery;
     * the completion must still reach `cb`, with the error, rather than be
     * dropped — dropping it would leak `opaque` and hang an app waiting on
     * it. Refused at once, it fires inside the call, on this thread. */
    fixture_t f;
    fixture_init(&f, 1);
    ASSERT_OK(kafka_producer_Producer_close(f.producer, NULL, &err));

    send_result_t result;
    memset(&result, 0, sizeof(result));
    send_cb_one(f.producer, "topic", -1, &result);

    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_TRUE(pthread_equal(pthread_self(), result.thread_id));
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));
    TEST_ASSERT_TRUE(result.had_error);
    TEST_ASSERT_NULL(result.future);
    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_LOCAL_ILLEGAL_STATE, result.error_code);
    TEST_ASSERT_EQUAL_STRING("MockProducer is already closed.", result.message);

    fixture_destroy(&f);
}

void test_flush_drains_async_queued_send(void) {
    /* B2: a record sent with send_cb is with the producer before flush
     * returns: the mock takes it inside the call, and flush drains one the
     * producer would have waited for. auto_complete=1, so once handed over it
     * completes at once. */
    fixture_t f;
    fixture_init(&f, 1);

    send_result_t result;
    memset(&result, 0, sizeof(result));
    send_cb_one(f.producer, "topic", -1, &result);

    ASSERT_OK(kafka_producer_Producer_flush(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_NOT_NULL(result.future);
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(result.future));
    kafka_common_KafkaFuture_destroy(result.future);

    fixture_destroy(&f);
}

void test_close_drains_async_queued_send(void) {
    /* B2: close flushes by default, so a record sent with send_cb is
     * produced, not lost to a close/send race. */
    fixture_t f;
    fixture_init(&f, 1);

    send_result_t result;
    memset(&result, 0, sizeof(result));
    send_cb_one(f.producer, "topic", -1, &result);

    ASSERT_OK(kafka_producer_Producer_close(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_NOT_NULL(result.future);
    kafka_common_KafkaFuture_destroy(result.future);

    fixture_destroy(&f);
}

void test_send_async_then_destroy(void) {
    /* B3: destroy right after a send whose record is still pending must not
     * use freed memory, and the `send_cb` completion fires exactly once. The
     * mock hands the record over inside `send_cb`, so the completion has fired
     * and nothing is owed before the destroy; the destroy, which runs no
     * callback, does not fire it again. auto_complete=0 leaves the record
     * itself pending, the teardown window the fix addressed. Repeated to widen
     * the race window. */
    for (int i = 0; i < 50; i++) {
        fixture_t f;
        fixture_init(&f, 0);
        send_result_t result;
        memset(&result, 0, sizeof(result));
        send_cb_one(f.producer, "topic", -1, &result);
        TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
        fixture_destroy(&f);
        TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
        if (result.future != NULL) {
            kafka_common_KafkaFuture_destroy(result.future);
        }
    }
}

void test_destroy_with_pending_cb_drops_it(void) {
    /* A completion still queued when the mock is destroyed is dropped, never
     * fired: `_destroy` runs no callback. The notify hook announced it,
     * nobody pumped. */
    fixture_t f;
    fixture_init(&f, 1);

    op_result_t flushed;
    memset(&flushed, 0, sizeof(flushed));
    kafka_producer_Producer_flush_cb(f.producer, NULL, on_operation, &flushed);
    TEST_ASSERT_TRUE(callback_pump_wait_notify(&f.pump));
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&flushed.fired));

    /* The queued completion is all the mock owes once the hook that
     * announced it has returned. */
    fixture_destroy_owing(&f);
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&flushed.fired));
}

// ---------------------------------------------------------------------------
// Flush
// ---------------------------------------------------------------------------

void test_flush(void) {
    fixture_t f;
    fixture_init(&f, 0);

    kafka_common_KafkaFuture_t *future = send_record(f.producer, "topic", -1, NULL, NULL);
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(future));
    TEST_ASSERT_FALSE(kafka_producer_MockProducer_flushed(f.mock));

    ASSERT_OK(kafka_producer_Producer_flush(f.producer, NULL, &err));
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_flushed(f.mock));

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Error inspection
// ---------------------------------------------------------------------------

void test_error_inspection(void) {
    fixture_t f;
    fixture_init(&f, 1);
    ASSERT_OK(kafka_producer_Producer_close(f.producer, NULL, &err));

    kafka_producer_ProducerRecord_t *record = make_record("topic", -1, NULL, NULL);
    kafka_common_KafkaFuture_t *future = NULL;
    kafka_common_Error_t *err = NULL;
    future = kafka_producer_Producer_send(f.producer, record, NULL, &err);
    kafka_producer_ProducerRecord_destroy(record);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(future);

    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_LOCAL_ILLEGAL_STATE, kafka_common_Error__enum(err));
    const char *msg = kafka_common_Error_message(err);
    TEST_ASSERT_NOT_NULL(msg);
    TEST_ASSERT_TRUE(strlen(msg) > 0);

    /* Every hierarchy predicate (CLAUDE.md §12.4) on a real handle, asserted
     * rather than merely called, so a predicate wired to the wrong Rust method
     * fails here.
     *
     * The producer was closed above, so `send` returns
     * `Error::local_illegal_state("MockProducer is already closed.")`. That
     * class is outside the `KafkaException` tree —
     * `java.lang.IllegalStateException` is a sibling, not a subclass — so
     * every hierarchy predicate answers false, including `is_kafka_error`.
     * Code and predicates are complementary, not redundant: the code names the
     * class, while the false predicates tell a C caller "you misused the
     * client" rather than "the broker reported an error". (Fatality is not
     * exported: `common.requests` is not a supported Kafka API — CLAUDE.md §4.) */
    TEST_ASSERT_FALSE(kafka_common_Error_is_kafka_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_api_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_retriable_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_refresh_retriable_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_invalid_metadata_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_authentication_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_authorization_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_invalid_configuration_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_unsupported_version_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_application_recoverable_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_invalid_offset_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_out_of_order_sequence_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_serialization_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_timeout_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_consumer_invalid_offset_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_consumer_offset_out_of_range_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_transaction_abortable_error(err));

    /* Every class also has its own predicate (CLAUDE.md §3), generated by
     * `cargo xtask generate-error-predicates`: true for this class (and any
     * subclass a later Java release adds), false for a sibling. The Rust test
     * `ffi_every_class_has_its_own_predicate` checks all of them against every
     * class; this spot check proves the generated exports link from C. */
    TEST_ASSERT_TRUE(kafka_common_Error_is_local_illegal_state_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_local_illegal_argument_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_local_concurrent_modification_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_topic_authorization_error(err));

    kafka_common_Error_destroy(err);
    fixture_destroy(&f);
}

void test_error_null_safety(void) {
    TEST_ASSERT_EQUAL_INT32(0, kafka_common_Error__enum(NULL));
    TEST_ASSERT_NULL(kafka_common_Error_message(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_retriable_error(NULL));
    /* Every predicate is null-tolerant and answers false. The hierarchy set is
     * listed here; the Rust test `ffi_every_class_has_its_own_predicate` covers
     * every generated class predicate, so a newly added one cannot skip this
     * contract. */
    TEST_ASSERT_FALSE(kafka_common_Error_is_kafka_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_api_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_refresh_retriable_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_invalid_metadata_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_authentication_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_authorization_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_invalid_configuration_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_unsupported_version_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_application_recoverable_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_invalid_offset_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_out_of_order_sequence_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_serialization_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_timeout_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_consumer_invalid_offset_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_consumer_offset_out_of_range_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_transaction_abortable_error(NULL));
    TEST_ASSERT_FALSE(kafka_common_Error_is_local_illegal_state_error(NULL));
    kafka_common_Error_destroy(NULL);  /* no-op */
}

// ---------------------------------------------------------------------------
// Per-variant payload accessors (CLAUDE.md §4: "Exceptions having additional
// fields in Java")
//
// The error is built with the Java static factory of its class, handed to
// `kafka_producer_MockProducer_error_next` (which takes ownership) and read
// back through the failed future, so the payload survives the round trip
// through the producer and `kafka_common_Error_<class>` extracts it. The
// Rust-side `ffi::common::tests` cover the same accessors directly.
// ---------------------------------------------------------------------------

/* Sends one record and fails it with `error` (consumed), returning the error
 * the future reports. Caller owns the returned handle and `*out_future`. */
static kafka_common_Error_t *trigger_error(fixture_t *f, kafka_common_Error_t *error,
                                           kafka_common_KafkaFuture_t **out_future) {
    *out_future = send_record(f->producer, "topic", -1, NULL, NULL);
    TEST_ASSERT_TRUE(error_next(f->mock, error));
    return get_error(*out_future);
}

void test_error_payload_topic_authorization(void) {
    fixture_t f;
    fixture_init(&f, 0);
    kafka_common_KafkaFuture_t *future = NULL;

    kafka_List_t *unauthorized = kafka_List_new();
    kafka_List_add(unauthorized, (void *)"topic-a");
    kafka_List_add(unauthorized, (void *)"topic-b");
    kafka_common_Error_t *err = trigger_error(&f, kafka_common_Error_topic_authorization(unauthorized), &future);
    kafka_List_destroy(unauthorized);

    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_TOPIC_AUTHORIZATION_FAILED, kafka_common_Error__enum(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_topic_authorization_error(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_authorization_error(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_api_error(err));

    const kafka_common_TopicAuthorizationError_t *handle = kafka_common_Error_topic_authorization_error(err);
    TEST_ASSERT_NOT_NULL(handle);
    kafka_List_t *topics = kafka_common_TopicAuthorizationError_unauthorized_topics(handle);
    TEST_ASSERT_NOT_NULL(topics);
    TEST_ASSERT_EQUAL_INT32(2, kafka_List_size(topics));
    /* A set in Java: order is not part of the contract. */
    const char *first = kafka_List_get(topics, 0);
    const char *second = kafka_List_get(topics, 1);
    TEST_ASSERT_TRUE((strcmp(first, "topic-a") == 0 && strcmp(second, "topic-b") == 0)
                     || (strcmp(first, "topic-b") == 0 && strcmp(second, "topic-a") == 0));
    kafka_List_destroy(topics);

    /* Wrong-variant extraction returns null. */
    TEST_ASSERT_NULL(kafka_common_Error_group_authorization_error(err));

    kafka_common_Error_destroy(err);
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_error_payload_group_authorization(void) {
    fixture_t f;
    fixture_init(&f, 0);
    kafka_common_KafkaFuture_t *future = NULL;
    kafka_common_Error_t *err = trigger_error(&f, kafka_common_Error_group_authorization("my-group"), &future);

    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_GROUP_AUTHORIZATION_FAILED, kafka_common_Error__enum(err));
    const kafka_common_GroupAuthorizationError_t *handle = kafka_common_Error_group_authorization_error(err);
    TEST_ASSERT_NOT_NULL(handle);
    /* Borrowed from the handle, like every `&str` getter. */
    TEST_ASSERT_EQUAL_STRING("my-group", kafka_common_GroupAuthorizationError_group_id(handle));

    TEST_ASSERT_NULL(kafka_common_Error_topic_authorization_error(err));

    kafka_common_Error_destroy(err);
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_error_payload_invalid_topic(void) {
    fixture_t f;
    fixture_init(&f, 0);
    kafka_common_KafkaFuture_t *future = NULL;

    kafka_List_t *invalid = kafka_List_new();
    kafka_List_add(invalid, (void *)"bad topic");
    kafka_common_Error_t *err = trigger_error(&f, kafka_common_Error_invalid_topics(invalid), &future);
    kafka_List_destroy(invalid);

    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_INVALID_TOPIC_ERROR, kafka_common_Error__enum(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_invalid_topic_error(err));
    const kafka_common_InvalidTopicError_t *handle = kafka_common_Error_invalid_topic(err);
    TEST_ASSERT_NOT_NULL(handle);
    kafka_List_t *topics = kafka_common_InvalidTopicError_invalid_topics(handle);
    TEST_ASSERT_NOT_NULL(topics);
    TEST_ASSERT_EQUAL_INT32(1, kafka_List_size(topics));
    TEST_ASSERT_EQUAL_STRING("bad topic", (const char *)kafka_List_get(topics, 0));
    kafka_List_destroy(topics);

    TEST_ASSERT_NULL(kafka_common_Error_topic_authorization_error(err));

    kafka_common_Error_destroy(err);
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_error_payload_throttling_quota_exceeded(void) {
    fixture_t f;
    fixture_init(&f, 0);
    kafka_common_KafkaFuture_t *future = NULL;
    kafka_common_Error_t *err = trigger_error(
        &f, kafka_common_Error_throttling_quota_exceeded(250, "slow down"), &future);

    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_THROTTLING_QUOTA_EXCEEDED, kafka_common_Error__enum(err));
    TEST_ASSERT_EQUAL_STRING("slow down", kafka_common_Error_message(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_throttling_quota_exceeded_error(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_retriable_error(err));
    const kafka_common_ThrottlingQuotaExceededError_t *handle =
        kafka_common_Error_throttling_quota_exceeded_error(err);
    TEST_ASSERT_NOT_NULL(handle);
    TEST_ASSERT_EQUAL_INT32(250, kafka_common_ThrottlingQuotaExceededError_throttle_time_ms(handle));

    TEST_ASSERT_NULL(kafka_common_Error_record_too_large_error(err));

    kafka_common_Error_destroy(err);
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_error_payload_record_too_large(void) {
    fixture_t f;
    fixture_init(&f, 0);
    kafka_common_KafkaFuture_t *future = NULL;
    kafka_common_Error_t *err = trigger_error(&f, kafka_common_Error_record_too_large("too big"), &future);

    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_MESSAGE_TOO_LARGE, kafka_common_Error__enum(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_record_too_large_error(err));
    const kafka_common_RecordTooLargeError_t *handle = kafka_common_Error_record_too_large_error(err);
    TEST_ASSERT_NOT_NULL(handle);
    /* Java's `recordTooLargePartitions` defaults to `null`, not an empty map —
     * the accessor must return NULL, not an empty map. */
    TEST_ASSERT_NULL(kafka_common_RecordTooLargeError_record_too_large_partitions(handle));

    TEST_ASSERT_NULL(kafka_common_Error_throttling_quota_exceeded_error(err));

    kafka_common_Error_destroy(err);
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Mock-specific: clear and history
// ---------------------------------------------------------------------------

void test_mock_clear(void) {
    fixture_t f;
    fixture_init(&f, 1);

    kafka_common_KafkaFuture_t *future = send_record(f.producer, "topic", -1, NULL, NULL);
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    kafka_producer_MockProducer_clear(f.mock);
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// RecordMetadata getters
// ---------------------------------------------------------------------------

void test_record_metadata_getters(void) {
    fixture_t f;
    fixture_init(&f, 1);

    kafka_common_KafkaFuture_t *future = send_record(f.producer, "getter-topic", 7, &KEY, &VALUE);
    const kafka_producer_RecordMetadata_t *metadata = get_metadata(future);

    TEST_ASSERT_TRUE(kafka_producer_RecordMetadata_has_offset(metadata));
    TEST_ASSERT_EQUAL_INT64(0, kafka_producer_RecordMetadata_offset(metadata));
    TEST_ASSERT_EQUAL_INT32(7, kafka_producer_RecordMetadata_partition(metadata));
    TEST_ASSERT_EQUAL_STRING("getter-topic", kafka_producer_RecordMetadata_topic(metadata));
    TEST_ASSERT_FALSE(kafka_producer_RecordMetadata_has_timestamp(metadata));
    TEST_ASSERT_EQUAL_INT64(-1, kafka_producer_RecordMetadata_timestamp(metadata));

    /* `toString()`, owned. */
    char *text = kafka_producer_RecordMetadata_to_string(metadata);
    TEST_ASSERT_NOT_NULL(text);
    TEST_ASSERT_EQUAL_STRING("getter-topic-7@0", text);
    kafka_string_destroy(text);

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Queued (`_cb`) variants and the callback pump
// ---------------------------------------------------------------------------

void test_send_async_with_key_and_value(void) {
    fixture_t f;
    fixture_init(&f, 1);

    send_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_producer_ProducerRecord_t *record = make_record("async-topic", 3, &KEY, &VALUE);
    kafka_producer_Producer_send_cb(f.producer, record, NULL, on_send, &result);
    kafka_producer_ProducerRecord_destroy(record);

    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_NOT_NULL(result.future);

    const kafka_producer_RecordMetadata_t *metadata = get_metadata(result.future);
    TEST_ASSERT_EQUAL_INT64(0, kafka_producer_RecordMetadata_offset(metadata));
    TEST_ASSERT_EQUAL_INT32(3, kafka_producer_RecordMetadata_partition(metadata));
    TEST_ASSERT_EQUAL_STRING("async-topic", kafka_producer_RecordMetadata_topic(metadata));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    kafka_common_KafkaFuture_destroy(result.future);
    fixture_destroy(&f);
}

void test_send_async_null_key(void) {
    fixture_t f;
    fixture_init(&f, 1);

    send_result_t result;
    memset(&result, 0, sizeof(result));
    send_cb_one(f.producer, "topic", -1, &result);

    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_NOT_NULL(result.future);
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(result.future));

    kafka_common_KafkaFuture_destroy(result.future);
    fixture_destroy(&f);
}

void test_send_async_validation_error(void) {
    /* A record that fails validation never reaches `send_cb`: the builder
     * rejects it synchronously, so there is nothing to queue and no callback
     * to fire. (A NULL topic to the constructors is a precondition now.) */
    fixture_t f;
    fixture_init(&f, 1);

    kafka_producer_ProducerRecordOptionsBuilder_t *builder = kafka_producer_ProducerRecordOptionsBuilder_new();
    kafka_producer_ProducerRecordOptionsBuilder_set_value(builder, &VALUE);
    kafka_producer_ProducerRecordOptionsBuilder_set_partition(builder, 2);
    kafka_producer_ProducerRecordOptions_t *options = NULL;
    kafka_common_Error_t *err = NULL;
    options = kafka_producer_ProducerRecordOptionsBuilder_build(builder, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(options);
    TEST_ASSERT_TRUE(kafka_common_Error_is_local_illegal_argument_error(err));
    TEST_ASSERT_EQUAL_STRING("ProducerRecordOptionsBuilder::build: mandatory parameter `topic` was not set",
                             kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);
    kafka_producer_ProducerRecordOptionsBuilder_destroy(builder);

    /* Nothing was queued: the pump has nothing to run. */
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&f.pump.notified));

    fixture_destroy(&f);
}

void test_send_batch_async(void) {
    /* Three sends the mock takes at once complete inside their calls, in
     * sending order; the pump has nothing left to run for them. */
    fixture_t f;
    fixture_init(&f, 1);

    send_result_t results[3];
    memset(results, 0, sizeof(results));
    for (int i = 0; i < 3; i++) {
        send_cb_one(f.producer, "batch-topic", -1, &results[i]);
        TEST_ASSERT_EQUAL_INT(1, atomic_load(&results[i].fired));
    }

    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&f.pump.executed));
    for (int i = 0; i < 3; i++) {
        TEST_ASSERT_TRUE(pthread_equal(pthread_self(), results[i].thread_id));
        TEST_ASSERT_FALSE(results[i].had_error);
        TEST_ASSERT_NOT_NULL(results[i].future);
        /* In sending order: the i-th send got offset i. */
        TEST_ASSERT_EQUAL_INT64((int64_t)i, kafka_producer_RecordMetadata_offset(get_metadata(results[i].future)));
        kafka_common_KafkaFuture_destroy(results[i].future);
    }

    fixture_destroy(&f);
}

void test_future_get_async(void) {
    fixture_t f;
    fixture_init(&f, 1);

    kafka_common_KafkaFuture_t *future = send_record(f.producer, "fut-topic", 1, NULL, &VALUE);

    get_result_t result;
    memset(&result, 0, sizeof(result));
    /* The future belongs to the producer, so the delivery is queued on its
     * callback vector, not run inline. */
    kafka_common_KafkaFuture_get_cb(future, NULL, on_get, &result);
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&result.fired));

    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_TRUE(result.had_value);
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_EQUAL_INT32(1, result.partition);
    TEST_ASSERT_EQUAL_STRING("fut-topic", result.topic);

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_flush_async(void) {
    fixture_t f;
    fixture_init(&f, 0);

    kafka_common_KafkaFuture_t *future = send_record(f.producer, "topic", -1, NULL, NULL);
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(future));

    op_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_producer_Producer_flush_cb(f.producer, NULL, on_operation, &result);

    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_flushed(f.mock));

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_close_async(void) {
    fixture_t f;
    fixture_init(&f, 1);

    op_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_producer_Producer_close_cb(f.producer, NULL, on_operation, &result);

    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_closed(f.mock));

    fixture_destroy(&f);
}

/* close_with_timeout_cb closes the mock producer, a negative timeout too:
 * Java's `org.apache.kafka.clients.producer.MockProducer#close(Duration)` never reads
 * the timeout; only a KafkaProducer rejects it
 * (test_kafka_producer.c). */
void test_close_with_timeout_async(void) {
    int64_t timeouts[] = { 1000, -1 };
    for (size_t i = 0; i < sizeof(timeouts) / sizeof(timeouts[0]); i++) {
        fixture_t f;
        fixture_init(&f, 1);

        op_result_t result;
        memset(&result, 0, sizeof(result));
        kafka_producer_Producer_close_with_timeout_cb(f.producer, timeouts[i], NULL, on_operation, &result);

        TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
        TEST_ASSERT_FALSE(result.had_error);
        TEST_ASSERT_TRUE(kafka_producer_MockProducer_closed(f.mock));

        fixture_destroy(&f);
    }
}

/* close_with_timeout (sync) closes the mock producer, a negative timeout too
 * (see test_close_with_timeout_async); a send after it is rejected. */
void test_close_with_timeout(void) {
    int64_t timeouts[] = { 1000, -1 };
    for (size_t i = 0; i < sizeof(timeouts) / sizeof(timeouts[0]); i++) {
        fixture_t f;
        fixture_init(&f, 1);

        ASSERT_OK(kafka_producer_Producer_close_with_timeout(f.producer, timeouts[i], NULL, &err));
        TEST_ASSERT_TRUE(kafka_producer_MockProducer_closed(f.mock));

        kafka_producer_ProducerRecord_t *record = make_record("t", -1, NULL, NULL);
        kafka_common_KafkaFuture_t *future = NULL;
        kafka_common_Error_t *err = NULL;
        future = kafka_producer_Producer_send(f.producer, record, NULL, &err);
        TEST_ASSERT_NOT_NULL(err);
        TEST_ASSERT_EQUAL_STRING("MockProducer is already closed.", kafka_common_Error_message(err));
        TEST_ASSERT_NULL(future);
        kafka_common_Error_destroy(err);
        kafka_producer_ProducerRecord_destroy(record);

        fixture_destroy(&f);
    }
}

void test_async_callbacks_single_thread(void) {
    /* Every queued completion runs on the thread that calls
     * `execute_callbacks`, and nothing runs before that call. The mock takes
     * a `send_cb` record at once, firing its completion inside the call, so
     * the queued completions here are delivery callbacks, queued as
     * `complete_next` resolves each record. */
    fixture_t f;
    fixture_init(&f, 0);

    record_result_t results[5];
    memset(results, 0, sizeof(results));
    kafka_common_KafkaFuture_t *futures[5];
    for (int i = 0; i < 5; i++) {
        kafka_producer_ProducerRecord_t *record = make_record("thread-topic", -1, NULL, &VALUE);
        results[i].producer = f.producer;
        kafka_producer_Callback_t *callback = kafka_producer_Callback_new_async(&results[i], on_completion);
        ASSERT_OK(futures[i] = kafka_producer_Producer_send_with_callback(f.producer, record, callback, NULL, &err));
        kafka_producer_ProducerRecord_destroy(record);
    }
    for (int i = 0; i < 5; i++) {
        TEST_ASSERT_TRUE(complete_next(f.mock));
    }

    /* The hook announces the first completion; none has fired yet. */
    TEST_ASSERT_TRUE(callback_pump_wait_notify(&f.pump));
    for (int i = 0; i < 5; i++) {
        TEST_ASSERT_EQUAL_INT(0, atomic_load(&results[i].fired));
    }

    for (int i = 0; i < 5; i++) {
        TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &results[i].fired, 1));
    }
    for (int i = 0; i < 5; i++) {
        TEST_ASSERT_TRUE(pthread_equal(pthread_self(), results[i].thread_id));
        TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(futures[i]));
        kafka_common_KafkaFuture_destroy(futures[i]);
    }

    fixture_destroy(&f);
}

void test_callbacks_notify_fires_once_per_transition(void) {
    /* `set_callbacks_notify` fires once each time the vector goes from empty
     * to non-empty; `execute_callbacks` returns how many it ran. The mock
     * completes sends on the calling thread, so the sequence is
     * deterministic. */
    fixture_t f;
    fixture_init(&f, 0);

    record_result_t results[3];
    memset(results, 0, sizeof(results));
    kafka_common_KafkaFuture_t *futures[3];
    for (int i = 0; i < 3; i++) {
        kafka_producer_ProducerRecord_t *record = make_record("notify-topic", -1, NULL, &VALUE);
        results[i].producer = f.producer;
        kafka_producer_Callback_t *callback = kafka_producer_Callback_new_async(&results[i], on_completion);
        ASSERT_OK(futures[i] = kafka_producer_Producer_send_with_callback(f.producer, record, callback, NULL, &err));
        kafka_producer_ProducerRecord_destroy(record);
    }
    /* Nothing completed: no transition, nothing to run. */
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&f.pump.notified));
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));

    /* Three completions queued while the vector is non-empty: one notify. */
    TEST_ASSERT_TRUE(complete_next(f.mock));
    TEST_ASSERT_TRUE(complete_next(f.mock));
    TEST_ASSERT_TRUE(complete_next(f.mock));
    TEST_ASSERT_TRUE(callback_pump_wait_notify(&f.pump));
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&f.pump.notified));
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&results[0].fired));

    TEST_ASSERT_EQUAL_INT32(3, callback_pump_execute(&f.pump));
    for (int i = 0; i < 3; i++) {
        TEST_ASSERT_EQUAL_INT(1, atomic_load(&results[i].fired));
        TEST_ASSERT_EQUAL_INT64((int64_t)i, results[i].offset);
    }
    /* Drained: a second pump runs nothing. */
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));

    /* Empty -> non-empty again: a second notify. */
    kafka_common_KafkaFuture_t *fourth = send_record(f.producer, "notify-topic", -1, NULL, &VALUE);
    op_result_t flushed;
    memset(&flushed, 0, sizeof(flushed));
    kafka_producer_Producer_flush_cb(f.producer, NULL, on_operation, &flushed);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &flushed.fired, 1));
    TEST_ASSERT_EQUAL_INT(2, atomic_load(&f.pump.notified));
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(fourth));

    for (int i = 0; i < 3; i++) {
        kafka_common_KafkaFuture_destroy(futures[i]);
    }
    kafka_common_KafkaFuture_destroy(fourth);
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Transactions
//
// The transaction-control surface is exercised against the mock because the
// whole lifecycle then runs broker-free and deterministically. The history
// is the transactional-isolation probe: MockProducer only moves a record into
// the sent history when the transaction commits, so a record sent inside an
// open transaction is invisible there until `commit_transaction` returns.
//
// The concurrency guard around these five functions needs a control call to
// be slow enough to overlap with a second one, which no mock call is; that
// test therefore lives in test_kafka_producer.c.
// ---------------------------------------------------------------------------

/* A consumer whose group metadata the tests hand to
 * `send_offsets_to_transaction`, as in Java's
 * `producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata())`. */
typedef struct {
    kafka_consumer_MockConsumer_t *mock;    /* the class handle, which owns ... */
    kafka_consumer_Consumer_t *consumer;    /* ... this borrowed `__as_Consumer` view */
    kafka_consumer_ConsumerGroupMetadata_t *group_metadata;
} group_fixture_t;

static void group_init(group_fixture_t *g) {
    g->mock = NULL;
    ASSERT_OK(g->mock = kafka_consumer_MockConsumer_new("earliest", &err));
    g->consumer = kafka_consumer_MockConsumer__as_Consumer(g->mock);
    TEST_ASSERT_NOT_NULL(g->consumer);
    g->group_metadata = consumer_group_metadata(g->consumer);
    TEST_ASSERT_NOT_NULL(g->group_metadata);
}

static void group_destroy(group_fixture_t *g) {
    /* The metadata handle is borrowed by the producer calls, not consumed:
     * still ours to destroy. The view is never destroyed on its own. */
    kafka_consumer_ConsumerGroupMetadata_destroy(g->group_metadata);
    kafka_consumer_MockConsumer_destroy(g->mock);
}

/* A C-built offsets map: `kafka_common_TopicPartition_t *` ->
 * `kafka_consumer_OffsetAndMetadata_t *`, both owned by the caller (a map
 * built in C borrows its elements). */
typedef struct {
    kafka_Map_t *map;
    kafka_common_TopicPartition_t *partitions[4];
    kafka_consumer_OffsetAndMetadata_t *offsets[4];
    int count;
} offsets_fixture_t;

static void offsets_init(offsets_fixture_t *o) {
    o->map = kafka_Map_new();
    o->count = 0;
}

static void offsets_add(offsets_fixture_t *o, const char *topic, int32_t partition,
                        kafka_consumer_OffsetAndMetadata_t *oam) {
    TEST_ASSERT_NOT_NULL(oam);
    o->partitions[o->count] = kafka_common_TopicPartition_new(topic, partition);
    o->offsets[o->count] = oam;
    kafka_Map_put(o->map, o->partitions[o->count], oam);
    o->count++;
}

static void offsets_destroy(offsets_fixture_t *o) {
    kafka_Map_destroy(o->map);
    for (int i = 0; i < o->count; i++) {
        kafka_common_TopicPartition_destroy(o->partitions[i]);
        kafka_consumer_OffsetAndMetadata_destroy(o->offsets[i]);
    }
}

static kafka_consumer_OffsetAndMetadata_t *offset_and_metadata(int64_t offset, int32_t leader_epoch,
                                                               const char *metadata) {
    kafka_consumer_OffsetAndMetadata_t *oam = NULL;
    kafka_common_Error_t *err = NULL;
    oam = kafka_consumer_OffsetAndMetadata_with_leader_epoch_metadata(
        offset, leader_epoch, metadata, &err);
    TEST_ASSERT_NULL(err);
    return oam;
}

/* The offset the newest commit in `consumerGroupOffsetsHistory()` staged for
 * `group` / `tp`, borrowed from `history`, or NULL, as a Java caller indexes
 * the returned maps. */
static const kafka_consumer_OffsetAndMetadata_t *committed_offset(const kafka_List_t *history,
                                                                  const char *group, const char *topic,
                                                                  int32_t partition) {
    kafka_common_TopicPartition_t *tp = kafka_common_TopicPartition_new(topic, partition);
    const kafka_consumer_OffsetAndMetadata_t *oam = NULL;
    for (int32_t i = kafka_List_size(history) - 1; i >= 0 && oam == NULL; i--) {
        const kafka_Map_t *groups = (const kafka_Map_t *)kafka_List_get(history, i);
        const kafka_Map_t *offsets = (const kafka_Map_t *)kafka_Map_get(groups, (void *)group);
        if (offsets != NULL) {
            oam = (const kafka_consumer_OffsetAndMetadata_t *)kafka_Map_get(offsets, tp);
        }
    }
    kafka_common_TopicPartition_destroy(tp);
    return oam;
}

/* Reads every field of the committed offset back. Without this the test
 * passes even if the forwarding transposes partitions/offsets, drops
 * leader_epochs, or stages an empty map. */
static void assert_committed(kafka_producer_MockProducer_t *mock, const char *group,
                             const char *topic, int32_t partition, int64_t offset,
                             int32_t leader_epoch, const char *metadata) {
    kafka_List_t *history = kafka_producer_MockProducer_consumer_group_offsets_history(mock);
    const kafka_consumer_OffsetAndMetadata_t *oam = committed_offset(history, group, topic, partition);
    TEST_ASSERT_NOT_NULL(oam);
    TEST_ASSERT_EQUAL_INT64(offset, kafka_consumer_OffsetAndMetadata_offset(oam));
    /* `leaderEpoch()` is an `Optional<Integer>`: -1 stands for empty. */
    TEST_ASSERT_EQUAL_INT32(leader_epoch < 0 ? -1 : leader_epoch, kafka_consumer_OffsetAndMetadata_leader_epoch(oam));
    TEST_ASSERT_EQUAL_STRING(metadata, kafka_consumer_OffsetAndMetadata_metadata(oam));
    kafka_List_destroy(history);
}

void test_transaction_commit_publishes_records(void) {
    fixture_t f;
    fixture_init(&f, 1);

    TEST_ASSERT_FALSE(kafka_producer_MockProducer_transaction_initialized(f.mock));
    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_transaction_initialized(f.mock));
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_transaction_in_flight(f.mock));

    send_one(f.producer, "txn-topic");
    /* Uncommitted: not in the sent history yet, but in the uncommitted one. */
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));
    kafka_List_t *uncommitted = kafka_producer_MockProducer_uncommitted_records(f.mock);
    TEST_ASSERT_EQUAL_INT32(1, kafka_List_size(uncommitted));
    kafka_List_destroy(uncommitted);

    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_transaction_committed(f.mock));
    TEST_ASSERT_FALSE(kafka_producer_MockProducer_transaction_in_flight(f.mock));
    TEST_ASSERT_EQUAL_INT64(1, kafka_producer_MockProducer_commit_count(f.mock));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    fixture_destroy(&f);
}

void test_transaction_abort_discards_records(void) {
    fixture_t f;
    fixture_init(&f, 1);

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));

    /* First transaction commits, so the history has a known non-zero baseline. */
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    send_one(f.producer, "txn-topic");
    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    /* Second transaction aborts: its record never reaches the history. */
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    send_one(f.producer, "txn-topic");
    ASSERT_OK(kafka_producer_Producer_abort_transaction(f.producer, NULL, &err));
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_transaction_aborted(f.mock));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    fixture_destroy(&f);
}

void test_transaction_commit_drains_async_queued_send(void) {
    /* A record queued with send_cb that had *returned* before
     * commit_transaction is included in the transaction: commit drains the
     * submission queue first (the same drain flush/close use), so the queued
     * record is handed to the producer and committed. Without the drain the
     * record would race the commit and the history could still be 0 when
     * commit returns. */
    fixture_t f;
    fixture_init(&f, 1);
    send_result_t result;
    memset(&result, 0, sizeof(result));

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));

    send_cb_one(f.producer, "txn-topic", -1, &result);
    /* Uncommitted (and possibly still queued): not in the sent history yet. */
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));

    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_FALSE(result.had_error);
    kafka_common_KafkaFuture_destroy(result.future);

    fixture_destroy(&f);
}

void test_transaction_abort_drains_async_queued_send(void) {
    /* Counterpart: a record queued with send_cb before abort is drained
     * (handed to the producer) and then discarded with the aborted
     * transaction, exactly as a synchronous send would be — it never reaches
     * the committed history, nor the *next* transaction's. */
    fixture_t f;
    fixture_init(&f, 1);
    send_result_t result;
    memset(&result, 0, sizeof(result));

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));

    send_cb_one(f.producer, "txn-topic", -1, &result);

    ASSERT_OK(kafka_producer_Producer_abort_transaction(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));
    /* Handed over before the abort, so its completion arrives; it is simply
     * not committed. */
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_FALSE(result.had_error);
    kafka_common_KafkaFuture_destroy(result.future);

    /* A following transaction commits a synchronous record; the aborted
     * record must not reappear, so the history is exactly 1. */
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    send_one(f.producer, "txn-topic");
    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    fixture_destroy(&f);
}

void test_transaction_send_offsets(void) {
    fixture_t f;
    fixture_init(&f, 1);
    group_fixture_t g;
    group_init(&g);

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    send_one(f.producer, "txn-topic");

    offsets_fixture_t o;
    offsets_init(&o);
    offsets_add(&o, "input-topic", 0, offset_and_metadata(42, 5, "committed-by-txn"));
    kafka_consumer_OffsetAndMetadata_t *plain = NULL;
    ASSERT_OK(plain = kafka_consumer_OffsetAndMetadata_new(7, &err)); /* no epoch, no metadata */
    offsets_add(&o, "input-topic", 1, plain);

    TEST_ASSERT_FALSE(kafka_producer_MockProducer_sent_offsets(f.mock));
    ASSERT_OK(kafka_producer_Producer_send_offsets_to_transaction(f.producer, o.map, g.group_metadata, NULL, &err));
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_sent_offsets(f.mock));
    /* The map was copied during the call. */
    offsets_destroy(&o);

    /* Staged, not yet committed. */
    kafka_Map_t *uncommitted = kafka_producer_MockProducer_uncommitted_offsets(f.mock);
    TEST_ASSERT_NOT_NULL(uncommitted);
    TEST_ASSERT_EQUAL_INT32(1, kafka_Map_size(uncommitted)); /* one group */
    kafka_Map_destroy(uncommitted);
    const char *group_id = kafka_consumer_ConsumerGroupMetadata_group_id(g.group_metadata);
    kafka_List_t *history = kafka_producer_MockProducer_consumer_group_offsets_history(f.mock);
    TEST_ASSERT_EQUAL_INT32(0, kafka_List_size(history));
    kafka_List_destroy(history);

    /* Inside an open transaction an empty map is a no-op that succeeds. This
     * is the one state where the two backends agree — see
     * test_transaction_send_offsets_zero_count_outside_transaction. */
    kafka_Map_t *empty = kafka_Map_new();
    ASSERT_OK(kafka_producer_Producer_send_offsets_to_transaction(f.producer, empty, g.group_metadata, NULL, &err));
    kafka_Map_destroy(empty);

    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    /* The commit is in the group-offsets history: one map per commit. */
    history = kafka_producer_MockProducer_consumer_group_offsets_history(f.mock);
    TEST_ASSERT_EQUAL_INT32(1, kafka_List_size(history));

    assert_committed(f.mock, group_id, "input-topic", 0, 42, 5, "committed-by-txn");
    assert_committed(f.mock, group_id, "input-topic", 1, 7, -1, "");

    /* A partition or group that was never staged is not reported. */
    TEST_ASSERT_NULL(committed_offset(history, group_id, "input-topic", 2));
    TEST_ASSERT_NULL(committed_offset(history, "other-group", "input-topic", 0));
    kafka_List_destroy(history);

    group_destroy(&g);
    fixture_destroy(&f);
}

void test_transaction_send_offsets_zero_count_outside_transaction(void) {
    /* An empty map stages nothing, but whether it *succeeds* is backend-specific,
     * and both behaviours are faithful to their Java counterpart:
     *
     *   - MockProducer verifies transaction state before the empty-map check
     *     (`org.apache.kafka.clients.producer.MockProducer#sendOffsetsToTransaction`),
     *     so this errors.
     *   - KafkaProducer short-circuits the empty map before consulting transaction
     *     state (`org.apache.kafka.clients.producer.KafkaProducer#sendOffsetsToTransaction`),
     *     so the same call returns success there.
     *
     * This pins the mock half. */
    fixture_t f;
    fixture_init(&f, 1);
    group_fixture_t g;
    group_init(&g);
    kafka_Map_t *empty = kafka_Map_new();

    /* Before init_transactions. */
    ASSERT_ERROR_MESSAGE(
        kafka_producer_Producer_send_offsets_to_transaction(f.producer, empty, g.group_metadata, NULL, &err),
        "MockProducer hasn't been initialized for transactions.");

    /* Initialized, but no transaction open. */
    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_ERROR_MESSAGE(
        kafka_producer_Producer_send_offsets_to_transaction(f.producer, empty, g.group_metadata, NULL, &err),
        "There is no open transaction.");

    /* Inside a transaction it succeeds, and stages nothing. */
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_send_offsets_to_transaction(f.producer, empty, g.group_metadata, NULL, &err));
    TEST_ASSERT_FALSE(kafka_producer_MockProducer_sent_offsets(f.mock));

    ASSERT_OK(kafka_producer_Producer_abort_transaction(f.producer, NULL, &err));
    kafka_Map_destroy(empty);
    group_destroy(&g);
    fixture_destroy(&f);
}

void test_transaction_send_offsets_rejection_releases_guard(void) {
    /* send_offsets_to_transaction runs inside the transaction-control guard,
     * so an early failure has to release the flag. If it did not, the
     * producer would be permanently wedged and every later control call
     * rejected — which is what the follow-up calls here detect. */
    fixture_t f;
    fixture_init(&f, 1);
    group_fixture_t g;
    group_init(&g);

    /* An invalid offset is rejected when the `OffsetAndMetadata` is built,
     * before any producer call, with Java's message. */
    kafka_consumer_OffsetAndMetadata_t *bad = NULL;
    kafka_common_Error_t *err = NULL;
    bad = kafka_consumer_OffsetAndMetadata_new(-5, &err);
    TEST_ASSERT_NULL(bad);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_TRUE(kafka_common_Error_is_local_illegal_argument_error(err));
    TEST_ASSERT_EQUAL_STRING("Invalid negative offset", kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);

    offsets_fixture_t o;
    offsets_init(&o);
    offsets_add(&o, "input-topic", 0, offset_and_metadata(11, -1, NULL));

    /* Rejected *inside* the guard: the mock's own state check fails before a
     * transaction is open. */
    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_ERROR_MESSAGE(
        kafka_producer_Producer_send_offsets_to_transaction(f.producer, o.map, g.group_metadata, NULL, &err),
        "There is no open transaction.");

    /* The flag must have been released, so ordinary use continues. */
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_send_offsets_to_transaction(f.producer, o.map, g.group_metadata, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));

    const char *group_id = kafka_consumer_ConsumerGroupMetadata_group_id(g.group_metadata);
    assert_committed(f.mock, group_id, "input-topic", 0, 11, -1, "");

    offsets_destroy(&o);
    group_destroy(&g);
    fixture_destroy(&f);
}

void test_transaction_commit_error_requires_abort(void) {
    fixture_t f;
    fixture_init(&f, 1);

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    send_one(f.producer, "txn-topic");

    /* The installed error fails the next commit; the mock takes ownership of
     * it. A timed-out commit is the case a caller must abort rather than
     * retry. Setup-only, so it is issued before the control call it affects. */
    kafka_producer_MockProducer_set_commit_transaction_error(
        f.mock, kafka_common_Error_timeout("commit timed out"));

    kafka_common_Error_t *err = NULL;
    kafka_producer_Producer_commit_transaction(f.producer, NULL, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_FALSE(is_txn_guard_error(err));
    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_REQUEST_TIMED_OUT, kafka_common_Error__enum(err));
    TEST_ASSERT_EQUAL_STRING("commit timed out", kafka_common_Error_message(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_timeout_error(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_retriable_error(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_api_error(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_kafka_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_transaction_abortable_error(err));
    /* Fatality is deliberately not exported (CLAUDE.md §4: `common.requests`
     * is not a supported Kafka API). `request_utils::is_fatal_error` is
     * authentication || authorization || one of five standalone classes, and
     * a timeout is none of them — so assert the exported halves. */
    TEST_ASSERT_FALSE(kafka_common_Error_is_authentication_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_authorization_error(err));
    kafka_common_Error_destroy(err);
    /* The failed commit left the transaction open and the records uncommitted. */
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_transaction_in_flight(f.mock));
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));

    /* The error stays installed until cleared. */
    kafka_producer_MockProducer_set_commit_transaction_error(
        f.mock, kafka_common_Error_transaction_aborted_message("aborted by broker"));
    err = NULL;
    kafka_producer_Producer_commit_transaction(f.producer, NULL, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_TRANSACTION_ABORTED, kafka_common_Error__enum(err));
    TEST_ASSERT_EQUAL_STRING("aborted by broker", kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);

    /* Clearing (NULL) must actually remove the installed error: prove it
     * against commit_transaction itself, which is the call the hook affects. */
    kafka_producer_MockProducer_set_commit_transaction_error(f.mock, NULL);
    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    /* And the transaction really was open until then, so a fresh one behaves. */
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    send_one(f.producer, "txn-topic");
    ASSERT_OK(kafka_producer_Producer_abort_transaction(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    fixture_destroy(&f);
}

void test_transaction_success_does_not_require_abort(void) {
    fixture_t f;
    fixture_init(&f, 1);

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));

    /* Begin twice: the second call is an ordinary illegal-state failure, which
     * must NOT be reported as requiring an abort. */
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    kafka_common_Error_t *err = NULL;
    kafka_producer_Producer_begin_transaction(f.producer, NULL, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_FALSE(is_txn_guard_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_transaction_abortable_error(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_local_illegal_state_error(err));
    TEST_ASSERT_EQUAL_STRING("Transaction already started", kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);

    /* Null handle is defined as false, like the other error accessors. */
    TEST_ASSERT_FALSE(kafka_common_Error_is_transaction_abortable_error(NULL));

    ASSERT_OK(kafka_producer_Producer_abort_transaction(f.producer, NULL, &err));
    fixture_destroy(&f);
}

void test_transaction_requires_init_first(void) {
    fixture_t f;
    fixture_init(&f, 1);

    /* Every control method fails before init_transactions has run. */
    ASSERT_ERROR_MESSAGE(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err),
                         "MockProducer hasn't been initialized for transactions.");
    ASSERT_ERROR_MESSAGE(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err),
                         "MockProducer hasn't been initialized for transactions.");
    ASSERT_ERROR_MESSAGE(kafka_producer_Producer_abort_transaction(f.producer, NULL, &err),
                         "MockProducer hasn't been initialized for transactions.");

    /* init twice is also an error (already initialized). */
    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_ERROR_MESSAGE(kafka_producer_Producer_init_transactions(f.producer, NULL, &err),
                         "MockProducer has already been initialized for transactions.");

    fixture_destroy(&f);
}

void test_transaction_commit_flushes_pending_sends(void) {
    /* auto_complete=0 leaves every send pending, so a transaction can hold
     * several unresolved sends at once. Neither the sends nor their futures
     * are covered by the transaction-control guard, and the commit is what
     * resolves them: Java's commitTransaction() flushes before committing. */
    fixture_t f;
    fixture_init(&f, 0);

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));

    kafka_common_KafkaFuture_t *futures[3];
    for (int i = 0; i < 3; i++) {
        futures[i] = send_record(f.producer, "txn-topic", -1, NULL, &VALUE);
        /* Still pending, and invisible in the sent history. */
        TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(futures[i]));
    }
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));

    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));

    for (int i = 0; i < 3; i++) {
        TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(futures[i]));
        TEST_ASSERT_EQUAL_INT64((int64_t)i, kafka_producer_RecordMetadata_offset(get_metadata(futures[i])));
        kafka_common_KafkaFuture_destroy(futures[i]);
    }
    TEST_ASSERT_EQUAL_INT32(3, history_count(f.mock));

    fixture_destroy(&f);
}

void test_transaction_fenced_producer(void) {
    /* `fenceProducer()`: every later control call fails with
     * `ProducerFencedException`, a `send` with a `KafkaException` whose cause
     * is the fenced error
     * (`org.apache.kafka.clients.producer.MockProducer#send(ProducerRecord,Callback)`). */
    fixture_t f;
    fixture_init(&f, 1);

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_MockProducer_fence_producer(f.mock, &err));

    kafka_common_Error_t *err = NULL;
    kafka_producer_Producer_commit_transaction(f.producer, NULL, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_PRODUCER_FENCED, kafka_common_Error__enum(err));
    TEST_ASSERT_EQUAL_STRING("MockProducer is fenced.", kafka_common_Error_message(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_api_error(err));
    kafka_common_Error_destroy(err);

    kafka_producer_ProducerRecord_t *record = make_record("topic", -1, NULL, NULL);
    kafka_common_KafkaFuture_t *future = NULL;
    err = NULL;
    future = kafka_producer_Producer_send(f.producer, record, NULL, &err);
    kafka_producer_ProducerRecord_destroy(record);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(future);
    TEST_ASSERT_EQUAL_STRING("MockProducer is fenced.", kafka_common_Error_message(err));
    TEST_ASSERT_TRUE(kafka_common_Error_is_kafka_error(err));
    TEST_ASSERT_FALSE(kafka_common_Error_is_api_error(err));
    kafka_common_Error_destroy(err);

    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Queued (`_cb`) transaction control
//
// The non-blocking twins of the blocking transaction-control functions. Each
// returns immediately and reports its outcome through a completion queued on
// the callback vector, so every assertion here pumps the vector first.
// ---------------------------------------------------------------------------

void test_transaction_async_full_lifecycle(void) {
    /* init -> begin -> send -> commit through the queued entry points, in the
     * order the Python client drives them. A record sent inside the open
     * transaction is invisible in the sent history until the commit completes. */
    fixture_t f;
    fixture_init(&f, 1);

    op_result_t init;
    memset(&init, 0, sizeof(init));
    kafka_producer_Producer_init_transactions_cb(f.producer, NULL, on_operation, &init);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &init.fired, 1));
    TEST_ASSERT_FALSE(init.had_error);

    op_result_t begin;
    memset(&begin, 0, sizeof(begin));
    kafka_producer_Producer_begin_transaction_cb(f.producer, NULL, on_operation, &begin);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &begin.fired, 1));
    TEST_ASSERT_FALSE(begin.had_error);
    TEST_ASSERT_TRUE(pthread_equal(pthread_self(), begin.thread_id));

    send_one(f.producer, "txn-topic");
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));

    op_result_t commit;
    memset(&commit, 0, sizeof(commit));
    kafka_producer_Producer_commit_transaction_cb(f.producer, NULL, on_operation, &commit);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &commit.fired, 1));
    TEST_ASSERT_FALSE(commit.had_error);
    TEST_ASSERT_TRUE(pthread_equal(pthread_self(), commit.thread_id));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    fixture_destroy(&f);
}

void test_transaction_async_abort(void) {
    /* The abort_transaction_cb happy path: a record sent inside an aborted
     * transaction never reaches the sent history. */
    fixture_t f;
    fixture_init(&f, 1);

    op_result_t init;
    memset(&init, 0, sizeof(init));
    kafka_producer_Producer_init_transactions_cb(f.producer, NULL, on_operation, &init);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &init.fired, 1));
    TEST_ASSERT_FALSE(init.had_error);

    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    send_one(f.producer, "txn-topic");

    op_result_t abort;
    memset(&abort, 0, sizeof(abort));
    kafka_producer_Producer_abort_transaction_cb(f.producer, NULL, on_operation, &abort);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &abort.fired, 1));
    TEST_ASSERT_FALSE(abort.had_error);
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));

    fixture_destroy(&f);
}

void test_transaction_async_commit_drains_async_queued_send(void) {
    /* The queued commit variant, like the blocking one, drains the submission
     * queue before it runs, so a record queued by send_cb that had *returned*
     * before commit_transaction_cb is handed to the producer and committed.
     * This proves the drain lives in the shared control path, not only in
     * the blocking one. */
    fixture_t f;
    fixture_init(&f, 1);
    send_result_t record;
    memset(&record, 0, sizeof(record));

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));

    send_cb_one(f.producer, "txn-topic", -1, &record);
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));

    op_result_t commit;
    memset(&commit, 0, sizeof(commit));
    kafka_producer_Producer_commit_transaction_cb(f.producer, NULL, on_operation, &commit);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &commit.fired, 1));
    TEST_ASSERT_FALSE(commit.had_error);
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &record.fired, 1));
    TEST_ASSERT_FALSE(record.had_error);
    kafka_common_KafkaFuture_destroy(record.future);

    fixture_destroy(&f);
}

void test_transaction_async_begin_drains_async_queued_send(void) {
    /* begin_transaction_cb drains the submission queue before it runs, like
     * the other control operations: a record queued by send_cb that had
     * returned before the call is handed to the producer outside the
     * transaction, so it is in the sent history as soon as the begin
     * completes. Had the begin run first, the record would be staged in the
     * transaction and the history would stay empty until the commit. */
    fixture_t f;
    fixture_init(&f, 1);
    send_result_t record;
    memset(&record, 0, sizeof(record));

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));

    send_cb_one(f.producer, "txn-topic", -1, &record);

    op_result_t begin;
    memset(&begin, 0, sizeof(begin));
    kafka_producer_Producer_begin_transaction_cb(f.producer, NULL, on_operation, &begin);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &begin.fired, 1));
    TEST_ASSERT_FALSE(begin.had_error);
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &record.fired, 1));
    TEST_ASSERT_FALSE(record.had_error);
    kafka_common_KafkaFuture_destroy(record.future);

    send_one(f.producer, "txn-topic");
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));
    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(2, history_count(f.mock));

    fixture_destroy(&f);
}

void test_transaction_async_abort_drains_async_queued_send(void) {
    /* Counterpart: a record queued by send_cb before abort_transaction_cb is
     * drained and then discarded with the aborted transaction — never in the
     * committed history. A following blocking transaction commits exactly one
     * record, proving the aborted record was discarded, not deferred. */
    fixture_t f;
    fixture_init(&f, 1);
    send_result_t record;
    memset(&record, 0, sizeof(record));

    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));

    send_cb_one(f.producer, "txn-topic", -1, &record);

    op_result_t abort;
    memset(&abort, 0, sizeof(abort));
    kafka_producer_Producer_abort_transaction_cb(f.producer, NULL, on_operation, &abort);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &abort.fired, 1));
    TEST_ASSERT_FALSE(abort.had_error);
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &record.fired, 1));
    TEST_ASSERT_FALSE(record.had_error);
    kafka_common_KafkaFuture_destroy(record.future);

    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    send_one(f.producer, "txn-topic");
    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    fixture_destroy(&f);
}

void test_transaction_async_send_offsets(void) {
    /* send_offsets_to_transaction_cb happy path: the offsets map is copied on
     * the calling thread (so it may be destroyed once the call returns) and
     * staged against the group; the queued commit then confirms them. Read
     * every field back, as the blocking test does. */
    fixture_t f;
    fixture_init(&f, 1);
    group_fixture_t g;
    group_init(&g);

    op_result_t init;
    memset(&init, 0, sizeof(init));
    kafka_producer_Producer_init_transactions_cb(f.producer, NULL, on_operation, &init);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &init.fired, 1));
    TEST_ASSERT_FALSE(init.had_error);

    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    send_one(f.producer, "txn-topic");

    offsets_fixture_t o;
    offsets_init(&o);
    offsets_add(&o, "input-topic", 0, offset_and_metadata(42, 5, "committed-by-txn"));
    kafka_consumer_OffsetAndMetadata_t *plain = NULL;
    ASSERT_OK(plain = kafka_consumer_OffsetAndMetadata_new(7, &err));
    offsets_add(&o, "input-topic", 1, plain);

    TEST_ASSERT_FALSE(kafka_producer_MockProducer_sent_offsets(f.mock));
    op_result_t offsets_done;
    memset(&offsets_done, 0, sizeof(offsets_done));
    kafka_producer_Producer_send_offsets_to_transaction_cb(
        f.producer, o.map, g.group_metadata, NULL, on_operation, &offsets_done);
    offsets_destroy(&o);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &offsets_done.fired, 1));
    TEST_ASSERT_FALSE(offsets_done.had_error);
    TEST_ASSERT_TRUE(kafka_producer_MockProducer_sent_offsets(f.mock));

    op_result_t commit;
    memset(&commit, 0, sizeof(commit));
    kafka_producer_Producer_commit_transaction_cb(f.producer, NULL, on_operation, &commit);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &commit.fired, 1));
    TEST_ASSERT_FALSE(commit.had_error);
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));

    const char *group_id = kafka_consumer_ConsumerGroupMetadata_group_id(g.group_metadata);
    assert_committed(f.mock, group_id, "input-topic", 0, 42, 5, "committed-by-txn");
    assert_committed(f.mock, group_id, "input-topic", 1, 7, -1, "");

    group_destroy(&g);
    fixture_destroy(&f);
}

void test_transaction_async_send_offsets_rejection_releases_guard(void) {
    /* send_offsets_to_transaction_cb runs inside the transaction-control
     * guard, so a failure is an early return that must release the flag —
     * otherwise the producer would wedge and every later control call would
     * be rejected. The queued mirror of the blocking test. */
    fixture_t f;
    fixture_init(&f, 1);
    group_fixture_t g;
    group_init(&g);

    offsets_fixture_t o;
    offsets_init(&o);
    offsets_add(&o, "input-topic", 0, offset_and_metadata(11, -1, NULL));

    /* Rejected inside the guard: no transaction is open. The error must be
     * the state error, not the guard rejection (which would mean the flag
     * leaked from a prior call). */
    ASSERT_OK(kafka_producer_Producer_init_transactions(f.producer, NULL, &err));
    op_result_t rejected;
    memset(&rejected, 0, sizeof(rejected));
    kafka_producer_Producer_send_offsets_to_transaction_cb(
        f.producer, o.map, g.group_metadata, NULL, on_operation, &rejected);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &rejected.fired, 1));
    TEST_ASSERT_TRUE(rejected.had_error);
    TEST_ASSERT_FALSE(rejected.was_guard_error);
    TEST_ASSERT_EQUAL_STRING("There is no open transaction.", rejected.message);

    /* The flag must have been released, so ordinary use continues. */
    ASSERT_OK(kafka_producer_Producer_begin_transaction(f.producer, NULL, &err));
    op_result_t ok;
    memset(&ok, 0, sizeof(ok));
    kafka_producer_Producer_send_offsets_to_transaction_cb(
        f.producer, o.map, g.group_metadata, NULL, on_operation, &ok);
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &ok.fired, 1));
    TEST_ASSERT_FALSE(ok.had_error);
    ASSERT_OK(kafka_producer_Producer_commit_transaction(f.producer, NULL, &err));

    const char *group_id = kafka_consumer_ConsumerGroupMetadata_group_id(g.group_metadata);
    assert_committed(f.mock, group_id, "input-topic", 0, 11, -1, "");

    offsets_destroy(&o);
    group_destroy(&g);
    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// Send with callback (future + Callback, mirrors Java's send(record, Callback))
// ---------------------------------------------------------------------------

/* `send_with_callback` of one record whose completion lands in `result`; the
 * send consumes the registration handle. The caller owns the future, which completes once the callback
 * reported. */
static kafka_common_KafkaFuture_t *send_with_callback(const kafka_producer_Producer_t *producer,
                                                      const char *topic, int32_t partition,
                                                      const void *key, const void *value,
                                                      record_result_t *result) {
    kafka_producer_ProducerRecord_t *record = make_record(topic, partition, key, value);
    result->producer = producer;
    kafka_producer_Callback_t *callback = kafka_producer_Callback_new_async(result, on_completion);
    kafka_common_KafkaFuture_t *future = NULL;
    kafka_common_Error_t *err = NULL;
    future = kafka_producer_Producer_send_with_callback(producer, record, callback, NULL, &err);
    kafka_producer_ProducerRecord_destroy(record);
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_NOT_NULL(future);
    return future;
}

void test_send_with_callback_fires_metadata_on_complete_next(void) {
    fixture_t f;
    fixture_init(&f, 0);

    record_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_common_KafkaFuture_t *future = send_with_callback(f.producer, "cb-topic", 4, &KEY, &VALUE, &result);

    /* auto_complete=0: nothing has completed yet, so neither the future nor
     * the callback has a result. */
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(future));
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&result.fired));
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));

    TEST_ASSERT_TRUE(complete_next(f.mock));
    /* Queued, not fired inline: the pump delivers exactly one callback. */
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&result.fired));
    TEST_ASSERT_EQUAL_INT32(1, callback_pump_execute(&f.pump));

    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_TRUE(result.had_metadata);
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_EQUAL_INT64(0, result.offset);
    TEST_ASSERT_EQUAL_INT32(4, result.partition);
    TEST_ASSERT_EQUAL_STRING("cb-topic", result.topic);

    /* The future reports the same outcome. */
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));
    const kafka_producer_RecordMetadata_t *metadata = get_metadata(future);
    TEST_ASSERT_EQUAL_INT64(result.offset, kafka_producer_RecordMetadata_offset(metadata));
    TEST_ASSERT_EQUAL_INT32(result.partition, kafka_producer_RecordMetadata_partition(metadata));
    TEST_ASSERT_EQUAL_STRING(result.topic, kafka_producer_RecordMetadata_topic(metadata));

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_send_with_callback_fires_error_on_error_next(void) {
    fixture_t f;
    fixture_init(&f, 0);

    record_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_common_KafkaFuture_t *future = send_with_callback(f.producer, "cb-err-topic", -1, NULL, NULL, &result);
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&result.fired));

    TEST_ASSERT_TRUE(error_next(f.mock, kafka_common_Error_timeout("test error")));

    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    /* Java's error path still hands the callback a placeholder metadata with
     * -1 for every unknown field (MockProducer.Completion.complete, and the
     * Callback.onCompletion javadoc: "an empty metadata with -1 value for all
     * fields except for topicPartition ... if an error occurred"). */
    TEST_ASSERT_TRUE(result.had_metadata);
    TEST_ASSERT_EQUAL_INT64(-1, result.offset);
    TEST_ASSERT_EQUAL_STRING("cb-err-topic", result.topic);
    TEST_ASSERT_TRUE(result.had_error);
    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_REQUEST_TIMED_OUT, result.error_code);

    /* The future reports the same failure. */
    kafka_common_Error_t *err = get_error(future);
    TEST_ASSERT_EQUAL_INT32(result.error_code, kafka_common_Error__enum(err));
    TEST_ASSERT_EQUAL_STRING("test error", kafka_common_Error_message(err));

    kafka_common_Error_destroy(err);
    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_send_with_callback_future_and_callback_agree(void) {
    fixture_t f;
    fixture_init(&f, 1);

    record_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_common_KafkaFuture_t *future = send_with_callback(f.producer, "agree-topic", 7, NULL, &VALUE, &result);

    /* auto_complete=1: the record completes during the send, but its future
     * only once the callback, queued, ran and reported, as Java completes it
     * after `onCompletion` returned. */
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(future));
    TEST_ASSERT_TRUE(callback_pump_until(&f.pump, &result.fired, 1));
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));
    const kafka_producer_RecordMetadata_t *metadata = get_metadata(future);

    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_TRUE(result.had_metadata);
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_EQUAL_INT64(kafka_producer_RecordMetadata_offset(metadata), result.offset);
    TEST_ASSERT_EQUAL_INT32(kafka_producer_RecordMetadata_partition(metadata), result.partition);
    TEST_ASSERT_EQUAL_STRING(kafka_producer_RecordMetadata_topic(metadata), result.topic);
    TEST_ASSERT_EQUAL_INT32(7, result.partition);

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

/* Pumps `producer` once from a helper thread and reports that thread's id. */
typedef struct {
    const kafka_producer_Producer_t *producer;
    int32_t executed;
    pthread_t thread_id;
} pump_thread_t;

static void *pump_thread(void *arg) {
    pump_thread_t *p = (pump_thread_t *)arg;
    p->thread_id = pthread_self();
    p->executed = kafka_producer_Producer__execute_callbacks(p->producer);
    return NULL;
}

void test_send_with_callback_runs_on_pumping_thread(void) {
    /* The delivery callback runs on whichever thread calls
     * `execute_callbacks` — here a helper thread, never the sending one and
     * never a Rust thread — and not before that call. */
    fixture_t f;
    fixture_init(&f, 1);

    record_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_common_KafkaFuture_t *future = send_with_callback(f.producer, "cb-thread-topic", -1, NULL, &VALUE, &result);

    /* Completed during the send (auto_complete=1), queued, announced... */
    TEST_ASSERT_TRUE(callback_pump_wait_notify(&f.pump));
    /* ...and not fired, so its future is not done either. */
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&result.fired));
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(future));

    pump_thread_t pumper = { f.producer, -1, pthread_self() };
    pthread_t thread;
    TEST_ASSERT_EQUAL_INT(0, pthread_create(&thread, NULL, pump_thread, &pumper));
    TEST_ASSERT_EQUAL_INT(0, pthread_join(thread, NULL));

    TEST_ASSERT_EQUAL_INT32(1, pumper.executed);
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_TRUE(pthread_equal(pumper.thread_id, result.thread_id));
    TEST_ASSERT_FALSE(pthread_equal(pthread_self(), result.thread_id));
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

/* Reports `callback_id` to `producer` from a helper thread. */
typedef struct {
    const kafka_producer_Producer_t *producer;
    int64_t callback_id;
} report_thread_t;

static void *report_thread(void *arg) {
    report_thread_t *r = (report_thread_t *)arg;
    kafka_producer_Producer__set_callback_result(r->producer, r->callback_id, NULL, NULL);
    return NULL;
}

void test_send_with_callback_deferred_report_from_another_thread(void) {
    /* A callback may report after it returned, from any thread: the future
     * completes on that report, with the record's own outcome. */
    fixture_t f;
    fixture_init(&f, 0);

    record_result_t result;
    memset(&result, 0, sizeof(result));
    result.defer = 1;
    kafka_common_KafkaFuture_t *future = send_with_callback(f.producer, "deferred-topic", 2, NULL, &VALUE, &result);

    TEST_ASSERT_TRUE(complete_next(f.mock));
    TEST_ASSERT_EQUAL_INT32(1, callback_pump_execute(&f.pump));
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    /* Ran, but not reported yet. */
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(future));

    report_thread_t reporter = { f.producer, result.callback_id };
    pthread_t thread;
    TEST_ASSERT_EQUAL_INT(0, pthread_create(&thread, NULL, report_thread, &reporter));
    TEST_ASSERT_EQUAL_INT(0, pthread_join(thread, NULL));

    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));
    const kafka_producer_RecordMetadata_t *metadata = get_metadata(future);
    TEST_ASSERT_EQUAL_INT32(2, kafka_producer_RecordMetadata_partition(metadata));
    TEST_ASSERT_EQUAL_STRING("deferred-topic", kafka_producer_RecordMetadata_topic(metadata));

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_flush_runs_the_delivery_callbacks_on_the_calling_thread(void) {
    /* `flush` completes the mock's records, then waits for the reports of
     * their callbacks, running the queued callbacks on its own thread
     * meanwhile: a caller pumping on one thread does not wait for itself. */
    fixture_t f;
    fixture_init(&f, 0);

    record_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_common_KafkaFuture_t *future = send_with_callback(f.producer, "flush-topic", -1, NULL, &VALUE, &result);
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&result.fired));

    ASSERT_OK(kafka_producer_Producer_flush(f.producer, NULL, &err));

    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_TRUE(pthread_equal(pthread_self(), result.thread_id));
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));
    /* Nothing left for the pump. */
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

/* Runs a blocking `flush` on a helper thread and records when it returned. */
typedef struct {
    const kafka_producer_Producer_t *producer;
    kafka_common_Error_t *err;
    atomic_int returned;
} flush_thread_t;

static void *flush_thread(void *arg) {
    flush_thread_t *t = (flush_thread_t *)arg;
    t->err = NULL;
    kafka_producer_Producer_flush(t->producer, NULL, &(t->err));
    atomic_store(&t->returned, 1);
    return NULL;
}

void test_flush_returns_only_after_the_callbacks_reported(void) {
    /* Java's `flush` returns after the callbacks of the records it flushed;
     * here after their reports, however late they come. */
    fixture_t f;
    fixture_init(&f, 0);

    record_result_t result;
    memset(&result, 0, sizeof(result));
    result.defer = 1;
    kafka_common_KafkaFuture_t *future = send_with_callback(f.producer, "flush-wait-topic", -1, NULL, &VALUE,
                                                            &result);

    flush_thread_t flusher;
    memset(&flusher, 0, sizeof(flusher));
    flusher.producer = f.producer;
    pthread_t thread;
    TEST_ASSERT_EQUAL_INT(0, pthread_create(&thread, NULL, flush_thread, &flusher));

    /* The flushing thread runs the callback itself... */
    for (int i = 0; i < 5000 && atomic_load(&result.fired) == 0; i++) {
        struct timespec ms = { 0, 1000000 };
        nanosleep(&ms, NULL);
    }
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_FALSE(pthread_equal(pthread_self(), result.thread_id));
    /* ...and keeps waiting for its report. */
    struct timespec settle = { 0, 100000000 };
    nanosleep(&settle, NULL);
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&flusher.returned));
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(future));

    kafka_producer_Producer__set_callback_result(f.producer, result.callback_id, NULL, NULL);
    TEST_ASSERT_EQUAL_INT(0, pthread_join(thread, NULL));
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&flusher.returned));
    TEST_ASSERT_NULL(flusher.err);
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));

    kafka_common_KafkaFuture_destroy(future);
    fixture_destroy(&f);
}

void test_destroy_completes_a_future_whose_callback_never_reported(void) {
    /* `_destroy` completes the callbacks still unreported as if each had
     * reported success, so their futures do not wait forever. */
    fixture_t f;
    fixture_init(&f, 0);

    record_result_t result;
    memset(&result, 0, sizeof(result));
    result.defer = 1;
    kafka_common_KafkaFuture_t *future = send_with_callback(f.producer, "unreported-topic", 3, NULL, &VALUE,
                                                            &result);
    TEST_ASSERT_TRUE(complete_next(f.mock));
    TEST_ASSERT_EQUAL_INT32(1, callback_pump_execute(&f.pump));
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(future));

    fixture_destroy(&f);

    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(future));
    const kafka_producer_RecordMetadata_t *metadata = get_metadata(future);
    TEST_ASSERT_EQUAL_INT32(3, kafka_producer_RecordMetadata_partition(metadata));
    kafka_common_KafkaFuture_destroy(future);
}

/* A synchronous callback that fails: it stores an error in `*out_err`, Java's
 * `onCompletion` throwing. */
static void failing_on_completion(void *self_, const kafka_producer_RecordMetadata_t *metadata,
                                  const kafka_common_Error_t *error, kafka_common_Error_t **out_err) {
    (void)metadata;
    (void)error;
    atomic_fetch_add((atomic_int *)self_, 1);
    *out_err = kafka_common_Error_local_illegal_state("the callback failed");
}

/* Fails the test unless `*err` is the error `failing_on_completion` stored;
 * frees it and resets the slot. */
static void assert_callback_error(kafka_common_Error_t **err) {
    TEST_ASSERT_NOT_NULL(*err);
    TEST_ASSERT_TRUE(kafka_common_Error_is_local_illegal_state_error(*err));
    TEST_ASSERT_EQUAL_STRING("the callback failed", kafka_common_Error_message(*err));
    kafka_common_Error_destroy(*err);
    *err = NULL;
}

/* Java's `MockProducer` calls `onCompletion` with no `try`: what the callback
 * throws leaves `completeNext()`, `errorNext()`, `flush()` and an
 * auto-completing `send()`, before the record's future is completed. So the C
 * call fails with the error the synchronous callback stored, and the future
 * stays not done. */
void test_a_failing_synchronous_callback_fails_the_completing_call(void) {
    fixture_t f;
    fixture_init(&f, 0);
    atomic_int calls = 0;
    kafka_producer_Callback_t *callback = kafka_producer_Callback_new(&calls, failing_on_completion);
    kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_new("cb-topic", &VALUE);
    kafka_common_Error_t *err = NULL;

    kafka_common_KafkaFuture_t *futures[3];
    for (int i = 0; i < 3; i++) {
        futures[i] = kafka_producer_Producer_send_with_callback(f.producer, record, callback, NULL, &err);
        TEST_ASSERT_NULL(err);
    }

    TEST_ASSERT_FALSE(kafka_producer_MockProducer_complete_next(f.mock, &err));
    assert_callback_error(&err);
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&calls));

    TEST_ASSERT_FALSE(
        kafka_producer_MockProducer_error_next(f.mock, kafka_common_Error_timeout("test error"), &err));
    assert_callback_error(&err);
    TEST_ASSERT_EQUAL_INT(2, atomic_load(&calls));

    kafka_producer_Producer_flush(f.producer, NULL, &err);
    assert_callback_error(&err);
    TEST_ASSERT_EQUAL_INT(3, atomic_load(&calls));

    for (int i = 0; i < 3; i++) {
        TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(futures[i]));
        kafka_common_KafkaFuture_destroy(futures[i]);
    }
    fixture_destroy(&f);

    /* An auto-completing mock completes the record inside `send`. */
    fixture_init(&f, 1);
    TEST_ASSERT_NULL(kafka_producer_Producer_send_with_callback(f.producer, record, callback, NULL, &err));
    assert_callback_error(&err);
    TEST_ASSERT_EQUAL_INT(4, atomic_load(&calls));
    fixture_destroy(&f);

    kafka_producer_Callback_destroy(callback);
    kafka_producer_ProducerRecord_destroy(record);
}

void test_send_with_callback_validation_error_no_callback(void) {
    /* A record that fails validation is rejected synchronously by the
     * builder: no future, no send, and the callback is never invoked. (A
     * NULL topic to the constructors is a precondition now.) */
    fixture_t f;
    fixture_init(&f, 1);

    record_result_t result;
    memset(&result, 0, sizeof(result));

    /* No topic. */
    kafka_producer_ProducerRecordOptionsBuilder_t *builder = kafka_producer_ProducerRecordOptionsBuilder_new();
    kafka_producer_ProducerRecordOptionsBuilder_set_value(builder, &VALUE);
    kafka_producer_ProducerRecordOptions_t *options = NULL;
    kafka_common_Error_t *err = NULL;
    options = kafka_producer_ProducerRecordOptionsBuilder_build(builder, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(options);
    TEST_ASSERT_EQUAL_STRING("ProducerRecordOptionsBuilder::build: mandatory parameter `topic` was not set",
                             kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);
    kafka_producer_ProducerRecordOptionsBuilder_destroy(builder);

    /* No value either: `value` is mandatory too (NULL is a value, "unset" is
     * not). */
    builder = kafka_producer_ProducerRecordOptionsBuilder_new();
    kafka_producer_ProducerRecordOptionsBuilder_set_topic(builder, "topic");
    err = NULL;
    options = kafka_producer_ProducerRecordOptionsBuilder_build(builder, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_EQUAL_STRING("ProducerRecordOptionsBuilder::build: mandatory parameter `value` was not set",
                             kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);
    kafka_producer_ProducerRecordOptionsBuilder_destroy(builder);

    /* Both set: the record builds, and a NULL value is Java's null. */
    builder = kafka_producer_ProducerRecordOptionsBuilder_new();
    kafka_producer_ProducerRecordOptionsBuilder_set_topic(builder, "topic");
    kafka_producer_ProducerRecordOptionsBuilder_set_value(builder, NULL);
    ASSERT_OK(options = kafka_producer_ProducerRecordOptionsBuilder_build(builder, &err));
    TEST_ASSERT_NOT_NULL(options);
    kafka_producer_ProducerRecordOptionsBuilder_destroy(builder);
    kafka_producer_ProducerRecord_t *record = NULL;
    ASSERT_OK(record = kafka_producer_ProducerRecord_with_options(options, &err));
    kafka_producer_ProducerRecordOptions_destroy(options);
    TEST_ASSERT_EQUAL_STRING("topic", kafka_producer_ProducerRecord_topic(record));
    TEST_ASSERT_NULL(kafka_producer_ProducerRecord_value(record));
    kafka_producer_ProducerRecord_destroy(record);

    /* Nothing was sent: no callback was queued. */
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&result.fired));
    TEST_ASSERT_EQUAL_INT32(0, history_count(f.mock));

    fixture_destroy(&f);
}

// ---------------------------------------------------------------------------
// `send_cb` tries the producer first
//
// `cb` fires inside the call, on the calling thread, for a record the
// producer takes at once (with the owned future) or refuses at once (with the
// owned error), and later, from the pump, for one queued on the submission
// task because the producer would have had to wait. The mock never waits, so
// it never queues; the queued outcome is test_kafka_producer.c's.
// ---------------------------------------------------------------------------

void test_send_cb_fires_inline_for_a_record_taken_at_once(void) {
    fixture_t f;
    fixture_init(&f, 1);

    kafka_producer_ProducerRecord_t *record = make_record("topic", 2, &KEY, &VALUE);
    send_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_producer_Producer_send_cb(f.producer, record, NULL, on_send, &result);
    kafka_producer_ProducerRecord_destroy(record);

    /* Taken at once: `cb` fired inside the call, on this thread, with the
     * done future; nothing was queued. */
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_TRUE(pthread_equal(pthread_self(), result.thread_id));
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_NOT_NULL(result.future);
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(result.future));
    const kafka_producer_RecordMetadata_t *metadata = get_metadata(result.future);
    TEST_ASSERT_EQUAL_STRING("topic", kafka_producer_RecordMetadata_topic(metadata));
    TEST_ASSERT_EQUAL_INT32(2, kafka_producer_RecordMetadata_partition(metadata));
    TEST_ASSERT_EQUAL_INT64(0, kafka_producer_RecordMetadata_offset(metadata));
    kafka_common_KafkaFuture_destroy(result.future);
    TEST_ASSERT_EQUAL_INT32(1, history_count(f.mock));
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));

    fixture_destroy(&f);
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
}

void test_send_cb_on_closed_producer_fires_inline(void) {
    /* Refused at once: the error reaches `cb` inside the call, on this
     * thread, before any hand-off, and nothing is queued
     * (test_send_async_on_closed_producer_fires_callback checks the error). */
    fixture_t f;
    fixture_init(&f, 1);
    ASSERT_OK(kafka_producer_Producer_close(f.producer, NULL, &err));

    kafka_producer_ProducerRecord_t *record = make_record("topic", -1, NULL, &VALUE);
    send_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_producer_Producer_send_cb(f.producer, record, NULL, on_send, &result);
    kafka_producer_ProducerRecord_destroy(record);

    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_TRUE(pthread_equal(pthread_self(), result.thread_id));
    TEST_ASSERT_TRUE(result.had_error);
    TEST_ASSERT_NULL(result.future);
    TEST_ASSERT_EQUAL_INT32(kafka_common_Error_LOCAL_ILLEGAL_STATE, result.error_code);
    TEST_ASSERT_EQUAL_STRING("MockProducer is already closed.", result.message);
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));

    fixture_destroy(&f);
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
}

void test_send_with_callback_cb_future_completes_after_the_callback_reported(void) {
    /* With a delivery callback, the future `cb` receives completes once the
     * callback reported, as `send_with_callback`'s does. */
    fixture_t f;
    fixture_init(&f, 0);

    record_result_t delivery;
    memset(&delivery, 0, sizeof(delivery));
    delivery.producer = f.producer;
    kafka_producer_Callback_t *callback = kafka_producer_Callback_new_async(&delivery, on_completion);
    kafka_producer_ProducerRecord_t *record = make_record("cb-topic", 4, &KEY, &VALUE);
    send_result_t result;
    memset(&result, 0, sizeof(result));
    kafka_producer_Producer_send_with_callback_cb(f.producer, record, callback, NULL, on_send, &result);
    kafka_producer_ProducerRecord_destroy(record);

    /* Taken at once (the mock never waits), so `cb` fired inside the call
     * with the future, but auto_complete=0: nothing has completed yet. */
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
    TEST_ASSERT_TRUE(pthread_equal(pthread_self(), result.thread_id));
    TEST_ASSERT_FALSE(result.had_error);
    TEST_ASSERT_NOT_NULL(result.future);
    TEST_ASSERT_FALSE(kafka_common_KafkaFuture_is_done(result.future));
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&delivery.fired));
    TEST_ASSERT_EQUAL_INT32(0, callback_pump_execute(&f.pump));

    TEST_ASSERT_TRUE(complete_next(f.mock));
    /* The delivery callback is queued, not fired inline; the pump runs it. */
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&delivery.fired));
    TEST_ASSERT_EQUAL_INT32(1, callback_pump_execute(&f.pump));
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&delivery.fired));
    TEST_ASSERT_TRUE(delivery.had_metadata);
    TEST_ASSERT_FALSE(delivery.had_error);
    TEST_ASSERT_EQUAL_INT32(4, delivery.partition);
    TEST_ASSERT_EQUAL_STRING("cb-topic", delivery.topic);

    /* The future reports the same outcome, once the callback reported. */
    TEST_ASSERT_TRUE(kafka_common_KafkaFuture_is_done(result.future));
    const kafka_producer_RecordMetadata_t *metadata = get_metadata(result.future);
    TEST_ASSERT_EQUAL_INT32(4, kafka_producer_RecordMetadata_partition(metadata));
    TEST_ASSERT_EQUAL_INT64(0, kafka_producer_RecordMetadata_offset(metadata));
    kafka_common_KafkaFuture_destroy(result.future);
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));

    fixture_destroy(&f);
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&result.fired));
}

// ---------------------------------------------------------------------------
// metrics() is a live view (Java's unmodifiable live map)
// ---------------------------------------------------------------------------

/* The view returned by metrics() sees a metric set_mock_metrics registers after
 * the call; an iterator taken before it does not. */
static void test_metrics_is_a_live_view(void) {
    fixture_t f;
    fixture_init(&f, 1);
    kafka_common_metrics_MetricsView_t *view = kafka_producer_Producer_metrics(f.producer);
    TEST_ASSERT_NOT_NULL(view);
    TEST_ASSERT_EQUAL_INT32(0, kafka_common_metrics_MetricsView_len(view));

    /* A registry's built-in `count` metric stands in for a producer metric. */
    kafka_common_metrics_Metrics_t *registry = kafka_common_metrics_Metrics_new();
    kafka_common_MetricName_t *count = kafka_common_metrics_Metrics_metric_name_with_description(
        registry, "count", "kafka-metrics-count", "total number of registered metrics");
    kafka_common_metrics_KafkaMetric_t *metric = kafka_common_metrics_Metrics_metric(registry, count);
    TEST_ASSERT_NOT_NULL(metric);
    kafka_producer_MockProducer_set_mock_metrics(f.mock, count, metric);
    TEST_ASSERT_EQUAL_INT32(1, kafka_common_metrics_MetricsView_len(view));
    TEST_ASSERT_EQUAL_INT8(1, kafka_common_metrics_MetricsView_contains_key(view, count));

    kafka_Iterator_t *held = kafka_common_metrics_MetricsView_iterator(view);
    kafka_common_MetricName_t *other = kafka_common_metrics_Metrics_metric_name(registry, "other", "g");
    kafka_producer_MockProducer_set_mock_metrics(f.mock, other, metric);
    TEST_ASSERT_EQUAL_INT32(2, kafka_common_metrics_MetricsView_len(view));
    kafka_common_metrics_KafkaMetric_t *found = kafka_common_metrics_MetricsView_get(view, other);
    TEST_ASSERT_NOT_NULL(found);
    kafka_common_metrics_KafkaMetric_destroy(found);

    int held_count = 0;
    while (kafka_Iterator_has_next(held)) {
        const kafka_Map_Entry_t *entry = kafka_Iterator_next(held);
        const kafka_common_MetricName_t *name = kafka_Map_Entry_key(entry);
        TEST_ASSERT_EQUAL_STRING("count", kafka_common_MetricName_name(name));
        TEST_ASSERT_NOT_NULL(kafka_Map_Entry_value(entry));
        held_count++;
    }
    TEST_ASSERT_EQUAL_INT(1, held_count);
    kafka_Iterator_destroy(held);

    kafka_Iterator_t *it = kafka_common_metrics_MetricsView_iterator(view);
    int count_now = 0;
    while (kafka_Iterator_has_next(it)) {
        kafka_Iterator_next(it);
        count_now++;
    }
    TEST_ASSERT_EQUAL_INT(2, count_now);
    kafka_Iterator_destroy(it);

    kafka_common_MetricName_destroy(other);
    kafka_common_metrics_KafkaMetric_destroy(metric);
    kafka_common_MetricName_destroy(count);
    kafka_common_metrics_Metrics_destroy(registry);
    fixture_destroy(&f);
    /* The view outlives the producer. */
    TEST_ASSERT_EQUAL_INT32(2, kafka_common_metrics_MetricsView_len(view));
    kafka_common_metrics_MetricsView_destroy(view);
}

int main(void) {
    UNITY_BEGIN();

    /* Lifecycle */
    RUN_TEST(test_create_and_destroy);
    RUN_TEST(test_destroy_null);

    /* Send */
    RUN_TEST(test_send_with_key_and_value);
    RUN_TEST(test_send_null_key);
    RUN_TEST(test_send_null_value);
    RUN_TEST(test_multiple_sends_incrementing_offsets);

    /* Manual complete */
    RUN_TEST(test_manual_complete);
    RUN_TEST(test_manual_error);
    RUN_TEST(test_complete_next_no_pending);

    /* Several records */
    RUN_TEST(test_send_batch);
    RUN_TEST(test_send_batch_partial_failure);

    /* Close */
    RUN_TEST(test_close_then_send);

    /* Queued send-path correctness (B1/B2/B3) */
    RUN_TEST(test_send_async_on_closed_producer_fires_callback);
    RUN_TEST(test_flush_drains_async_queued_send);
    RUN_TEST(test_close_drains_async_queued_send);
    RUN_TEST(test_send_async_then_destroy);
    RUN_TEST(test_destroy_with_pending_cb_drops_it);

    /* Flush */
    RUN_TEST(test_flush);

    /* Error */
    RUN_TEST(test_error_inspection);
    RUN_TEST(test_error_null_safety);
    RUN_TEST(test_error_payload_topic_authorization);
    RUN_TEST(test_error_payload_group_authorization);
    RUN_TEST(test_error_payload_invalid_topic);
    RUN_TEST(test_error_payload_throttling_quota_exceeded);
    RUN_TEST(test_error_payload_record_too_large);

    /* Mock-specific */
    RUN_TEST(test_mock_clear);

    /* RecordMetadata getters */
    RUN_TEST(test_record_metadata_getters);

    /* Queued (`_cb`) variants and the callback pump */
    RUN_TEST(test_send_async_with_key_and_value);
    RUN_TEST(test_send_async_null_key);
    RUN_TEST(test_send_async_validation_error);
    RUN_TEST(test_send_batch_async);
    RUN_TEST(test_future_get_async);
    RUN_TEST(test_flush_async);
    RUN_TEST(test_close_async);
    RUN_TEST(test_close_with_timeout_async);
    RUN_TEST(test_close_with_timeout);
    RUN_TEST(test_async_callbacks_single_thread);
    RUN_TEST(test_callbacks_notify_fires_once_per_transition);

    /* Transactions */
    RUN_TEST(test_transaction_commit_publishes_records);
    RUN_TEST(test_transaction_abort_discards_records);
    RUN_TEST(test_transaction_commit_drains_async_queued_send);
    RUN_TEST(test_transaction_abort_drains_async_queued_send);
    RUN_TEST(test_transaction_send_offsets);
    RUN_TEST(test_transaction_send_offsets_zero_count_outside_transaction);
    RUN_TEST(test_transaction_send_offsets_rejection_releases_guard);
    RUN_TEST(test_transaction_commit_error_requires_abort);
    RUN_TEST(test_transaction_success_does_not_require_abort);
    RUN_TEST(test_transaction_requires_init_first);
    RUN_TEST(test_transaction_commit_flushes_pending_sends);
    RUN_TEST(test_transaction_fenced_producer);
    RUN_TEST(test_transaction_async_full_lifecycle);
    RUN_TEST(test_transaction_async_abort);
    RUN_TEST(test_transaction_async_commit_drains_async_queued_send);
    RUN_TEST(test_transaction_async_begin_drains_async_queued_send);
    RUN_TEST(test_transaction_async_abort_drains_async_queued_send);
    RUN_TEST(test_transaction_async_send_offsets);
    RUN_TEST(test_transaction_async_send_offsets_rejection_releases_guard);

    /* Send with callback (future + Callback) */
    RUN_TEST(test_send_with_callback_fires_metadata_on_complete_next);
    RUN_TEST(test_send_with_callback_fires_error_on_error_next);
    RUN_TEST(test_send_with_callback_future_and_callback_agree);
    RUN_TEST(test_send_with_callback_runs_on_pumping_thread);
    RUN_TEST(test_send_with_callback_deferred_report_from_another_thread);
    RUN_TEST(test_flush_runs_the_delivery_callbacks_on_the_calling_thread);
    RUN_TEST(test_flush_returns_only_after_the_callbacks_reported);
    RUN_TEST(test_destroy_completes_a_future_whose_callback_never_reported);
    RUN_TEST(test_a_failing_synchronous_callback_fails_the_completing_call);
    RUN_TEST(test_send_with_callback_validation_error_no_callback);

    /* `send_cb` tries the producer first */
    RUN_TEST(test_send_cb_fires_inline_for_a_record_taken_at_once);
    RUN_TEST(test_send_cb_on_closed_producer_fires_inline);
    RUN_TEST(test_send_with_callback_cb_future_completes_after_the_callback_reported);

    /* metrics() */
    RUN_TEST(test_metrics_is_a_live_view);

    return UNITY_END();
}
