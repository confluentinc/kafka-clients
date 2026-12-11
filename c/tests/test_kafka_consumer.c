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

// KafkaConsumer through the C API, without a broker: the bootstrap server is
// unreachable, so only construction, configuration, subscription and the
// wakeup path are exercised. `kafka_consumer_KafkaConsumer_new` hands back an
// OWNED `kafka_consumer_KafkaConsumer_t`, freed with
// `kafka_consumer_KafkaConsumer_destroy`; the `Consumer` operations take its
// BORROWED `kafka_consumer_KafkaConsumer__as_Consumer` view.

#include <confluent_kafka.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <string.h>
#include <time.h>
#include "unity.h"
#include "test_filter.h"
#include "test_support.h"

void setUp(void) {}
void tearDown(void) {}

static void sleep_ms(long ms) {
    struct timespec ts = { ms / 1000, (ms % 1000) * 1000000L };
    nanosleep(&ts, NULL);
}

/* A `ConsumerConfig` from the three properties every test needs; the C-built
 * map borrows the strings and is freed here. */
static kafka_consumer_ConsumerConfig_t *create_config(const char *group_protocol) {
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, (void *)"bootstrap.servers", (void *)"localhost:9092");
    kafka_Map_put(props, (void *)"group.id", (void *)"test-group");
    kafka_Map_put(props, (void *)"group.protocol", (void *)group_protocol);
    kafka_common_Error_t *err = NULL;
    kafka_consumer_ConsumerConfig_t *config = kafka_consumer_ConsumerConfig_new(props, &err);
    kafka_Map_destroy(props);
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_NOT_NULL(config);
    return config;
}

/* A KIP-848 consumer with no deserializers: records would carry
 * `kafka_Bytes_t *` keys and values. */
static kafka_consumer_KafkaConsumer_t *create_consumer(void) {
    kafka_consumer_ConsumerConfig_t *config = create_config("consumer");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_KafkaConsumer_t *kc = kafka_consumer_KafkaConsumer_new(config, NULL, NULL, &err);
    kafka_consumer_ConsumerConfig_destroy(config); /* copied by the constructor */
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_NOT_NULL(kc);
    return kc;
}

// ---------------------------------------------------------------------------
// Construction
// ---------------------------------------------------------------------------

static void test_kafka_consumer_new_succeeds(void) {
    kafka_consumer_KafkaConsumer_t *kc = create_consumer();
    kafka_consumer_KafkaConsumer_destroy(kc);
}

// The map is the config's only input, as in Java: a missing `bootstrap.servers`
// is the `ConfigException`, and a `group.id` in the map reaches the consumer.
static void test_kafka_consumer_new_from_map(void) {
    kafka_Map_t *props = kafka_Map_new();
    kafka_common_Error_t *err = NULL;
    kafka_consumer_ConsumerConfig_t *config = kafka_consumer_ConsumerConfig_new(props, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(config);
    TEST_ASSERT_EQUAL_STRING("Missing required configuration \"bootstrap.servers\" which has no default value.",
                             kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);
    err = NULL;
    kafka_Map_put(props, (void *)"bootstrap.servers", (void *)"localhost:9092");
    kafka_Map_put(props, (void *)"group.id", (void *)"map-group");
    kafka_Map_put(props, (void *)"group.protocol", (void *)"consumer");
    config = kafka_consumer_ConsumerConfig_new(props, &err);
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_NOT_NULL(config);
    kafka_Map_destroy(props);

    kafka_consumer_KafkaConsumer_t *kc = kafka_consumer_KafkaConsumer_new(config, NULL, NULL, &err);
    TEST_ASSERT_NULL(err);
    kafka_consumer_ConsumerConfig_destroy(config);
    kafka_consumer_Consumer_t *consumer = kafka_consumer_KafkaConsumer__as_Consumer(kc);
    kafka_consumer_ConsumerGroupMetadata_t *metadata = kafka_consumer_Consumer_group_metadata(consumer, &err);
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_EQUAL_STRING("map-group", kafka_consumer_ConsumerGroupMetadata_group_id(metadata));
    kafka_consumer_ConsumerGroupMetadata_destroy(metadata);
    kafka_consumer_KafkaConsumer_destroy(kc);
}

// Deserializer interfaces are passed as borrowed `Deserializer_t` views of
// the concrete class handles, which the constructor takes over.
static void test_kafka_consumer_new_with_string_deserializers(void) {
    kafka_consumer_ConsumerConfig_t *config = create_config("consumer");
    kafka_common_serialization_StringDeserializer_t *key = kafka_common_serialization_StringDeserializer_new();
    kafka_common_serialization_StringDeserializer_t *value = kafka_common_serialization_StringDeserializer_new();
    kafka_common_Error_t *err = NULL;
    kafka_consumer_KafkaConsumer_t *kc =
        kafka_consumer_KafkaConsumer_new(config, kafka_common_serialization_StringDeserializer__as_Deserializer(key),
                                         kafka_common_serialization_StringDeserializer__as_Deserializer(value), &err);
    TEST_ASSERT_NULL(err);
    kafka_consumer_ConsumerConfig_destroy(config);
    TEST_ASSERT_NOT_NULL(kc);
    kafka_consumer_KafkaConsumer_destroy(kc);
    kafka_common_serialization_StringDeserializer_destroy(key);
    kafka_common_serialization_StringDeserializer_destroy(value);
}

// The classic group protocol is not supported by this client (see
// consumer-threading.md §20): the constructor fails with LocalUnsupportedOperation.
static void test_kafka_consumer_classic_protocol_rejected(void) {
    kafka_consumer_ConsumerConfig_t *config = create_config("classic");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_KafkaConsumer_t *kc = kafka_consumer_KafkaConsumer_new(config, NULL, NULL, &err);
    kafka_consumer_ConsumerConfig_destroy(config);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(kc); /* the failure value */
    TEST_ASSERT_TRUE(kafka_common_Error_is_local_unsupported_operation_error(err));
    TEST_ASSERT_EQUAL_INT(kafka_common_Error_LOCAL_UNSUPPORTED_OPERATION, kafka_common_Error__enum(err));
    TEST_ASSERT_EQUAL_STRING("Classic group protocol is not yet supported in this client; "
                             "set group.protocol=consumer (KIP-848).",
                             kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);
    err = NULL;

    /* GroupProtocol is a rule-3 enum: `of` round-trips both names. */
    const kafka_consumer_GroupProtocol_t *protocol = kafka_consumer_GroupProtocol_of("classic", &err);
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_EQUAL_PTR(kafka_consumer_GroupProtocol_classic(), protocol);
    TEST_ASSERT_EQUAL_INT(kafka_consumer_GroupProtocol_CLASSIC, kafka_consumer_GroupProtocol__enum(protocol));
    protocol = kafka_consumer_GroupProtocol_of("CONSUMER", &err); /* case-insensitive, as Java */
    TEST_ASSERT_NULL(err);
    TEST_ASSERT_EQUAL_PTR(kafka_consumer_GroupProtocol_consumer(), protocol);
    TEST_ASSERT_EQUAL_STRING("CONSUMER", kafka_consumer_GroupProtocol_name(protocol));
}

/* A C deserializer whose `close` keeps its `callback_id` and returns without
 * reporting, so the test reports it after the constructor returned. */
typedef struct {
    kafka_common_serialization_Deserializer_t *handle;
    atomic_int close_calls;
    atomic_llong close_id;
} late_close_deserializer_t;

static void late_close_deserialize(void *self, const char *topic, kafka_Bytes_t data, const kafka_CancellationToken_t *cancellation_token, int64_t callback_id) {
    (void)cancellation_token;
    (void)topic;
    (void)data;
    late_close_deserializer_t *imp = self;
    kafka_common_serialization_Deserializer__set_callback_result(imp->handle, callback_id, NULL, NULL);
}

static void late_close_close(void *self, const kafka_CancellationToken_t *cancellation_token, int64_t callback_id) {
    (void)cancellation_token;
    late_close_deserializer_t *imp = self;
    atomic_store(&imp->close_id, callback_id);
    atomic_fetch_add(&imp->close_calls, 1);
}

// A constructor that fails after taking the deserializers closes them, as
// Java's does (the constructor of
// `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer`), without waiting
// for a C `close` to report: the report arrives after the constructor returned, on the
// consumed handle, which stays valid for it (run under valgrind: no read of
// freed memory, no leak).
static void test_kafka_consumer_failed_new_keeps_a_closing_deserializer_until_it_reports(void) {
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, (void *)"bootstrap.servers", (void *)"localhost:9092");
    kafka_Map_put(props, (void *)"group.id", (void *)" ");
    kafka_Map_put(props, (void *)"group.protocol", (void *)"consumer");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_ConsumerConfig_t *config = kafka_consumer_ConsumerConfig_new(props, &err);
    kafka_Map_destroy(props);
    TEST_ASSERT_NULL(err);

    late_close_deserializer_t key = {0};
    late_close_deserializer_t value = {0};
    key.handle = kafka_common_serialization_Deserializer_new_async(&key, late_close_deserialize, NULL, NULL, NULL,
                                                                   late_close_close);
    value.handle = kafka_common_serialization_Deserializer_new_async(&value, late_close_deserialize, NULL, NULL,
                                                                     NULL, late_close_close);
    kafka_consumer_KafkaConsumer_t *kc = kafka_consumer_KafkaConsumer_new(config, key.handle, value.handle, &err);
    kafka_consumer_ConsumerConfig_destroy(config);
    TEST_ASSERT_NULL(kc);
    TEST_ASSERT_NOT_NULL(err);
    /* Java's `KafkaException("Failed to construct kafka consumer", t)` around
     * the `InvalidGroupIdException` (the constructor of
     * `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer`). */
    TEST_ASSERT_EQUAL_STRING("Failed to construct kafka consumer", kafka_common_Error_message(err));
    const kafka_common_Error_t *cause = kafka_common_Error_source(err);
    TEST_ASSERT_NOT_NULL(cause);
    TEST_ASSERT_TRUE(kafka_common_Error_is_invalid_group_id_error(cause));
    TEST_ASSERT_EQUAL_STRING("The configured group.id should not be an empty string or whitespace.",
                             kafka_common_Error_message(cause));
    kafka_common_Error_destroy(err);

    /* The key's `close` was called inside the constructor; the value's comes
     * after the key's reports, as Java closes them one after the other. */
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&key.close_calls));
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&value.close_calls));
    sleep_ms(50); /* the constructor's runtime is gone by now */
    kafka_common_serialization_Deserializer__set_callback_result(key.handle, atomic_load(&key.close_id), NULL, NULL);
    for (int i = 0; i < 1000 && atomic_load(&value.close_calls) == 0; i++) {
        sleep_ms(10);
    }
    TEST_ASSERT_EQUAL_INT(1, atomic_load(&value.close_calls));
    kafka_common_serialization_Deserializer__set_callback_result(value.handle, atomic_load(&value.close_id), NULL, NULL);
}

// ---------------------------------------------------------------------------
// Subscription
// ---------------------------------------------------------------------------

static void test_kafka_consumer_subscribe(void) {
    kafka_consumer_KafkaConsumer_t *kc = create_consumer();
    kafka_consumer_Consumer_t *consumer = kafka_consumer_KafkaConsumer__as_Consumer(kc);
    kafka_List_t *topics = kafka_List_new();
    kafka_List_add(topics, (void *)"test-topic");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_Consumer_subscribe_with_topics(consumer, topics, NULL, &err);
    TEST_ASSERT_NULL(err);
    kafka_List_destroy(topics);

    kafka_List_t *subs = consumer_subscription(consumer);
    TEST_ASSERT_EQUAL_INT32(1, kafka_List_size(subs));
    TEST_ASSERT_EQUAL_STRING("test-topic", (const char *)kafka_List_get(subs, 0));
    kafka_List_destroy(subs);
    kafka_consumer_KafkaConsumer_destroy(kc);
}

// ---------------------------------------------------------------------------
// Wakeup
// ---------------------------------------------------------------------------

// wakeup() before poll() makes that poll return Wakeup at once.
static void test_kafka_consumer_wakeup_before_poll(void) {
    kafka_consumer_KafkaConsumer_t *kc = create_consumer();
    kafka_consumer_Consumer_t *consumer = kafka_consumer_KafkaConsumer__as_Consumer(kc);
    kafka_List_t *topics = kafka_List_new();
    kafka_List_add(topics, (void *)"test-topic");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_Consumer_subscribe_with_topics(consumer, topics, NULL, &err);
    TEST_ASSERT_NULL(err);
    kafka_List_destroy(topics);

    kafka_consumer_Consumer_wakeup(consumer);
    kafka_consumer_ConsumerRecords_t *records = kafka_consumer_Consumer_poll(consumer, 1000, NULL, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(records);
    TEST_ASSERT_TRUE(kafka_common_Error_is_wakeup_error(err));
    kafka_common_Error_destroy(err);
    kafka_consumer_KafkaConsumer_destroy(kc);
}

static void *wakeup_after_delay(void *arg) {
    sleep_ms(200);
    kafka_consumer_Consumer_wakeup((kafka_consumer_Consumer_t *)arg);
    return NULL;
}

// wakeup() from another thread interrupts a blocking poll (the broker is
// unreachable, so the poll would otherwise run out its 10s timeout).
static void test_kafka_consumer_wakeup_from_other_thread(void) {
    kafka_consumer_KafkaConsumer_t *kc = create_consumer();
    kafka_consumer_Consumer_t *consumer = kafka_consumer_KafkaConsumer__as_Consumer(kc);
    kafka_List_t *topics = kafka_List_new();
    kafka_List_add(topics, (void *)"test-topic");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_Consumer_subscribe_with_topics(consumer, topics, NULL, &err);
    TEST_ASSERT_NULL(err);
    kafka_List_destroy(topics);

    pthread_t thread;
    TEST_ASSERT_EQUAL_INT(0, pthread_create(&thread, NULL, wakeup_after_delay, consumer));
    kafka_consumer_ConsumerRecords_t *records = kafka_consumer_Consumer_poll(consumer, 10000, NULL, &err);
    pthread_join(thread, NULL);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_NULL(records);
    TEST_ASSERT_TRUE(kafka_common_Error_is_wakeup_error(err));
    kafka_common_Error_destroy(err);
    kafka_consumer_KafkaConsumer_destroy(kc);
}

typedef struct {
    atomic_int fired;
    kafka_common_Error_t *error;
    pthread_t thread;
} poll_completion_t;

static void on_poll(kafka_consumer_ConsumerRecords_t *records, kafka_common_Error_t *error, void *opaque) {
    poll_completion_t *c = (poll_completion_t *)opaque;
    kafka_consumer_ConsumerRecords_destroy(records); /* NULL on failure */
    c->error = error;
    c->thread = pthread_self();
    atomic_fetch_add(&c->fired, 1);
}

// A `poll_cb` runs the poll off the calling thread; `wakeup()` interrupts
// it and its completion is queued for the pump, on this thread.
static void test_kafka_consumer_poll_cb_interrupted_by_wakeup(void) {
    kafka_consumer_KafkaConsumer_t *kc = create_consumer();
    kafka_consumer_Consumer_t *consumer = kafka_consumer_KafkaConsumer__as_Consumer(kc);
    callback_pump_t pump;
    consumer_callback_pump_install(&pump, consumer);
    kafka_List_t *topics = kafka_List_new();
    kafka_List_add(topics, (void *)"test-topic");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_Consumer_subscribe_with_topics(consumer, topics, NULL, &err);
    TEST_ASSERT_NULL(err);
    kafka_List_destroy(topics);

    poll_completion_t completion;
    memset(&completion, 0, sizeof(completion));
    atomic_init(&completion.fired, 0);
    kafka_consumer_Consumer_poll_cb(consumer, 10000, NULL, on_poll, &completion);

    /* In flight: a blocking call is Java's ConcurrentModificationException. */
    sleep_ms(100);
    kafka_consumer_Consumer_commit_sync(consumer, NULL, &err);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_TRUE(kafka_common_Error_is_local_concurrent_modification_error(err));
    TEST_ASSERT_EQUAL_STRING("KafkaConsumer is not safe for multi-threaded access.", kafka_common_Error_message(err));
    kafka_common_Error_destroy(err);
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&completion.fired));

    kafka_consumer_Consumer_wakeup(consumer); /* always allowed */
    TEST_ASSERT_TRUE(callback_pump_until(&pump, &completion.fired, 1));
    TEST_ASSERT_NOT_NULL(completion.error);
    TEST_ASSERT_TRUE(kafka_common_Error_is_wakeup_error(completion.error));
    TEST_ASSERT_TRUE(pthread_equal(pthread_self(), completion.thread));
    kafka_common_Error_destroy(completion.error);

    /* Free again. */
    kafka_List_t *subs = consumer_subscription(consumer);
    TEST_ASSERT_EQUAL_INT32(1, kafka_List_size(subs));
    kafka_List_destroy(subs);
    /* A notify hook may still be running; a destroy while it runs aborts. */
    TEST_ASSERT_TRUE(callback_pump_settle(&pump, 0));
    kafka_consumer_KafkaConsumer_destroy(kc);
    callback_pump_destroy(&pump);
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

// destroy() without close() releases the consumer without hanging.
static void test_kafka_consumer_destroy_without_close(void) {
    kafka_consumer_KafkaConsumer_t *kc = create_consumer();
    kafka_consumer_KafkaConsumer_destroy(kc);
}

static long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

// destroy() returns at once with a `poll_cb` with a long timeout in flight,
// and runs no callback: the poll's completion is dropped, never fired, while
// what destroy leaves running wakes the poll up and closes the consumer.
static void test_kafka_consumer_destroy_drops_a_waiting_poll_cb(void) {
    kafka_consumer_KafkaConsumer_t *kc = create_consumer();
    kafka_consumer_Consumer_t *consumer = kafka_consumer_KafkaConsumer__as_Consumer(kc);
    kafka_List_t *topics = kafka_List_new();
    kafka_List_add(topics, (void *)"test-topic");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_Consumer_subscribe_with_topics(consumer, topics, NULL, &err);
    TEST_ASSERT_NULL(err);
    kafka_List_destroy(topics);

    poll_completion_t completion;
    memset(&completion, 0, sizeof(completion));
    atomic_init(&completion.fired, 0);
    kafka_consumer_Consumer_poll_cb(consumer, 60000, NULL, on_poll, &completion);
    sleep_ms(100);
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&completion.fired));

    long started = now_ms();
    kafka_consumer_KafkaConsumer_destroy(kc);
    TEST_ASSERT_TRUE(now_ms() - started < 1000);
    sleep_ms(300);
    TEST_ASSERT_EQUAL_INT(0, atomic_load(&completion.fired));
}

// ---------------------------------------------------------------------------
// Cancellation token
// ---------------------------------------------------------------------------

// A new token is not cancelled until kafka_CancellationToken_cancel, and a
// second cancel changes nothing.
static void test_cancellation_token_cancel_and_is_cancelled(void) {
    kafka_CancellationToken_t *token = kafka_CancellationToken_new();
    TEST_ASSERT_NOT_NULL(token);
    TEST_ASSERT_EQUAL_INT8(0, kafka_CancellationToken_is_cancelled(token));
    kafka_CancellationToken_cancel(token);
    TEST_ASSERT_EQUAL_INT8(1, kafka_CancellationToken_is_cancelled(token));
    kafka_CancellationToken_cancel(token);
    TEST_ASSERT_EQUAL_INT8(1, kafka_CancellationToken_is_cancelled(token));
    kafka_CancellationToken_destroy(token);
    kafka_CancellationToken_destroy(NULL);
}

static void *cancel_after_delay(void *arg) {
    sleep_ms(200);
    kafka_CancellationToken_cancel((const kafka_CancellationToken_t *)arg);
    return NULL;
}

// Cancelling the token from another thread ends a blocking poll that would
// wait 60s on the unreachable broker, with an interrupt error; a token already
// cancelled is refused with an illegal-state error.
static void test_kafka_consumer_poll_cancelled_from_other_thread(void) {
    kafka_consumer_KafkaConsumer_t *kc = create_consumer();
    kafka_consumer_Consumer_t *consumer = kafka_consumer_KafkaConsumer__as_Consumer(kc);
    kafka_List_t *topics = kafka_List_new();
    kafka_List_add(topics, (void *)"test-topic");
    kafka_common_Error_t *err = NULL;
    kafka_consumer_Consumer_subscribe_with_topics(consumer, topics, NULL, &err);
    TEST_ASSERT_NULL(err);
    kafka_List_destroy(topics);

    kafka_CancellationToken_t *token = kafka_CancellationToken_new();
    pthread_t thread;
    TEST_ASSERT_EQUAL_INT(0, pthread_create(&thread, NULL, cancel_after_delay, token));
    long started = now_ms();
    kafka_consumer_ConsumerRecords_t *records = kafka_consumer_Consumer_poll(consumer, 60000, token, &err);
    TEST_ASSERT_TRUE(now_ms() - started < 10000);
    pthread_join(thread, NULL);
    TEST_ASSERT_NULL(records);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_TRUE(kafka_common_Error_is_interrupt_error(err));
    kafka_common_Error_destroy(err);
    err = NULL;

    records = kafka_consumer_Consumer_poll(consumer, 0, token, &err);
    TEST_ASSERT_NULL(records);
    TEST_ASSERT_NOT_NULL(err);
    TEST_ASSERT_EQUAL_INT(kafka_common_Error_LOCAL_ILLEGAL_STATE, kafka_common_Error__enum(err));
    kafka_common_Error_destroy(err);
    kafka_CancellationToken_destroy(token);
    kafka_consumer_KafkaConsumer_destroy(kc);
}

int main(void) {
    UNITY_BEGIN();
    RUN_TEST(test_kafka_consumer_new_succeeds);
    RUN_TEST(test_kafka_consumer_new_from_map);
    RUN_TEST(test_kafka_consumer_new_with_string_deserializers);
    RUN_TEST(test_kafka_consumer_classic_protocol_rejected);
    RUN_TEST(test_kafka_consumer_failed_new_keeps_a_closing_deserializer_until_it_reports);
    RUN_TEST(test_kafka_consumer_subscribe);
    RUN_TEST(test_kafka_consumer_wakeup_before_poll);
    RUN_TEST(test_kafka_consumer_wakeup_from_other_thread);
    RUN_TEST(test_kafka_consumer_poll_cb_interrupted_by_wakeup);
    RUN_TEST(test_kafka_consumer_destroy_without_close);
    RUN_TEST(test_kafka_consumer_destroy_drops_a_waiting_poll_cb);
    RUN_TEST(test_cancellation_token_cancel_and_is_cancelled);
    RUN_TEST(test_kafka_consumer_poll_cancelled_from_other_thread);
    return UNITY_END();
}
