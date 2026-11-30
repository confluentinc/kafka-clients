/*
 * Copyright 2026 Confluent Inc.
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
 * Consumes `my-topic` as a member of `my-group`, printing every record and
 * committing after each batch, until a poll returns no record or Ctrl-C is
 * pressed. A rebalance listener prints every change to the assignment and
 * commits the offsets consumed so far before partitions are revoked.
 */

#include <inttypes.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>

#include "confluent_kafka.h"
#include "debug_string.h"

#define TOPIC_NAME "my-topic"
#define GROUP_ID "my-group"
#define POLL_TIMEOUT_MS 30000

static const char *bootstrap_servers(void) {
    const char *servers = getenv("KAFKA_BOOTSTRAP_SERVERS");
    return servers != NULL ? servers : "localhost:9092";
}

/* `client-<random UUID>`, as `Uuid::new_v4()` formats it. */
static void client_id(char *buffer, size_t size) {
    kafka_common_Uuid_t *uuid = kafka_common_Uuid_random_uuid();
    uint64_t most = (uint64_t)kafka_common_Uuid_most_significant_bits(uuid);
    uint64_t least = (uint64_t)kafka_common_Uuid_least_significant_bits(uuid);
    kafka_common_Uuid_destroy(uuid);
    snprintf(buffer, size, "client-%08" PRIx64 "-%04" PRIx64 "-%04" PRIx64 "-%04" PRIx64 "-%012" PRIx64, most >> 32,
             (most >> 16) & 0xffff, most & 0xffff, least >> 48, least & (uint64_t)0xffffffffffff);
}

static void print_error(const char *prefix, const kafka_common_Error_t *error) {
    char *text = kafka_common_Error_to_string(error);
    fprintf(stderr, "%s: %s\n", prefix, text);
    kafka_string_destroy(text);
}

/* `partitions` as Rust's `{:?}` prints a `&[TopicPartition]`. */
static void print_partitions(const char *prefix, const kafka_List_t *partitions) {
    printf("%s: [", prefix);
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        const kafka_common_TopicPartition_t *partition = kafka_List_get(partitions, i);
        printf("%sTopicPartition { partition: %d, topic: ", i > 0 ? ", " : "",
               kafka_common_TopicPartition_partition(partition));
        print_debug_string(kafka_common_TopicPartition_topic(partition));
        printf(" }");
    }
    printf("]\n");
}

/* Prints every change to the assignment, and commits the offsets consumed so
 * far before partitions are revoked, so the member that takes them over
 * resumes where this one stopped. The listener runs inside `poll`, on the
 * thread calling it, so it calls back into the consumer through a
 * `ConsumerHandle`. */
typedef struct {
    const kafka_consumer_Consumer_t *consumer;
    const kafka_consumer_ConsumerHandle_t *handle;
} commit_on_revoke_listener_t;

static void on_partitions_revoked(void *self, const kafka_List_t *partitions, const kafka_CancellationToken_t *cancellation_token, int64_t callback_id) {
    (void)cancellation_token;
    commit_on_revoke_listener_t *listener = self;
    print_partitions("Partitions revoked", partitions);
    kafka_common_Error_t *error = NULL;
    kafka_consumer_ConsumerHandle_commit_sync(listener->handle, NULL, &error);
    /* A failed commit is the listener's failure, which `poll` reports. */
    kafka_consumer_Consumer__set_callback_result(listener->consumer, callback_id, NULL, error);
}

static void on_partitions_assigned(void *self, const kafka_List_t *partitions, const kafka_CancellationToken_t *cancellation_token, int64_t callback_id) {
    (void)cancellation_token;
    commit_on_revoke_listener_t *listener = self;
    print_partitions("Partitions assigned", partitions);
    kafka_consumer_Consumer__set_callback_result(listener->consumer, callback_id, NULL, NULL);
}

static void on_partitions_lost(void *self, const kafka_List_t *partitions, const kafka_CancellationToken_t *cancellation_token, int64_t callback_id) {
    (void)cancellation_token;
    commit_on_revoke_listener_t *listener = self;
    /* Lost partitions may already belong to another member, so a commit
     * could fail or overwrite theirs: only report them. */
    print_partitions("Partitions lost", partitions);
    kafka_consumer_Consumer__set_callback_result(listener->consumer, callback_id, NULL, NULL);
}

/* Wakes the consumer on Ctrl-C. A signal handler may not call into the
 * client, so SIGINT is blocked in every thread and this one waits for it. */
typedef struct {
    const kafka_consumer_ConsumerHandle_t *handle;
    sigset_t signals;
    volatile sig_atomic_t done;
} interrupt_watcher_t;

static void *watch_interrupts(void *arg) {
    interrupt_watcher_t *watcher = arg;
    int signal;
    while (sigwait(&watcher->signals, &signal) == 0 && !watcher->done) {
        kafka_consumer_ConsumerHandle_wakeup(watcher->handle);
    }
    return NULL;
}

static kafka_consumer_KafkaConsumer_t *create_kafka_consumer(kafka_common_serialization_StringDeserializer_t *key,
                                                             kafka_common_serialization_StringDeserializer_t *value,
                                                             kafka_common_Error_t **error) {
    char id[64];
    client_id(id, sizeof id);
    /* The map borrows the strings; ConsumerConfig_new copies them. */
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, "bootstrap.servers", (void *)bootstrap_servers());
    kafka_Map_put(props, "group.id", GROUP_ID);
    kafka_Map_put(props, "group.protocol", "consumer");
    kafka_Map_put(props, "client.id", id);

    printf("Kafka consumer properties: {\"bootstrap.servers\": ");
    print_debug_string(bootstrap_servers());
    printf(", \"group.id\": \"%s\", "
           "\"group.protocol\": \"consumer\", \"client.id\": \"%s\"}\n",
           GROUP_ID, id);

    kafka_consumer_ConsumerConfig_t *config = kafka_consumer_ConsumerConfig_new(props, error);
    kafka_Map_destroy(props);
    if (*error != NULL) {
        return NULL;
    }
    kafka_consumer_KafkaConsumer_t *consumer = kafka_consumer_KafkaConsumer_new(
        config, kafka_common_serialization_StringDeserializer__as_Deserializer(key),
        kafka_common_serialization_StringDeserializer__as_Deserializer(value), error);
    kafka_consumer_ConsumerConfig_destroy(config);
    return consumer;
}

/* Prints the records of one poll, freeing the strings the string
 * deserializers produced. */
static void print_records(const kafka_consumer_ConsumerRecords_t *records) {
    kafka_List_t *partitions = kafka_consumer_ConsumerRecords_partitions(records);
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        kafka_List_t *partition_records =
            kafka_consumer_ConsumerRecords_records_with_partition(records, kafka_List_get(partitions, i));
        for (int32_t j = 0; j < kafka_List_size(partition_records); j++) {
            const kafka_consumer_ConsumerRecord_t *record = kafka_List_get(partition_records, j);
            char *key = kafka_consumer_ConsumerRecord_key(record);
            char *value = kafka_consumer_ConsumerRecord_value(record);
            printf("Consumed record: key=");
            print_debug_optional(key);
            printf(", value=");
            print_debug_optional(value);
            printf("\n");
            kafka_string_destroy(key);
            kafka_string_destroy(value);
        }
        kafka_List_destroy(partition_records);
    }
    kafka_List_destroy(partitions);
}

/* Returns the error that ended the loop, or NULL. */
static kafka_common_Error_t *consume_loop(kafka_consumer_Consumer_t *consumer) {
    for (;;) {
        kafka_common_Error_t *error = NULL;
        kafka_consumer_ConsumerRecords_t *records = kafka_consumer_Consumer_poll(consumer, POLL_TIMEOUT_MS, NULL, &error);
        if (error != NULL) {
            if (kafka_common_Error_is_retriable_error(error)) {
                print_error("transient poll error, retrying", error);
                kafka_common_Error_destroy(error);
                continue;
            }
            if (kafka_common_Error_is_wakeup_error(error)) {
                kafka_common_Error_destroy(error);
                return NULL;
            }
            return error;
        }

        if (kafka_consumer_ConsumerRecords_is_empty(records)) {
            printf("No records consumed in this poll interval.\n");
            kafka_consumer_ConsumerRecords_destroy(records);
            return NULL;
        }

        print_records(records);
        kafka_consumer_ConsumerRecords_destroy(records);
        kafka_consumer_Consumer_commit_sync(consumer, NULL, &error);
        if (error != NULL) {
            return error;
        }
    }
}

int main(void) {
    /* Line-buffered even when piped, as Rust's stdout is. */
    setvbuf(stdout, NULL, _IOLBF, 0);
    /* Blocked before the client starts its threads, which inherit the mask, so
     * only the watcher receives SIGINT. */
    interrupt_watcher_t watcher = {.handle = NULL, .done = 0};
    sigemptyset(&watcher.signals);
    sigaddset(&watcher.signals, SIGINT);
    pthread_sigmask(SIG_BLOCK, &watcher.signals, NULL);

    kafka_common_serialization_StringDeserializer_t *key = kafka_common_serialization_StringDeserializer_new();
    kafka_common_serialization_StringDeserializer_t *value = kafka_common_serialization_StringDeserializer_new();
    kafka_common_Error_t *error = NULL;
    kafka_consumer_KafkaConsumer_t *kafka_consumer = create_kafka_consumer(key, value, &error);
    if (error == NULL) {
        printf("Kafka consumer created successfully.\n");
        kafka_consumer_Consumer_t *consumer = kafka_consumer_KafkaConsumer__as_Consumer(kafka_consumer);
        kafka_consumer_ConsumerHandle_t *handle = kafka_consumer_Consumer_handle(consumer);

        commit_on_revoke_listener_t state = {consumer, handle};
        kafka_consumer_ConsumerRebalanceListener_t *listener = kafka_consumer_ConsumerRebalanceListener_new(
            &state, on_partitions_revoked, on_partitions_assigned, on_partitions_lost);
        kafka_List_t *topics = kafka_List_new();
        kafka_List_add(topics, TOPIC_NAME);
        kafka_consumer_Consumer_subscribe_with_topics_listener(consumer, topics, listener, NULL, &error);
        kafka_List_destroy(topics);

        pthread_t watcher_thread;
        bool watching = false;
        if (error == NULL) {
            printf("Subscribed to topic: %s\n", TOPIC_NAME);
            watcher.handle = handle;
            watching = pthread_create(&watcher_thread, NULL, watch_interrupts, &watcher) == 0;
            error = consume_loop(consumer);
        }

        kafka_common_Error_t *close_error = NULL;
        kafka_consumer_Consumer_close(consumer, NULL, &close_error);
        if (error == NULL) {
            error = close_error;
        } else {
            kafka_common_Error_destroy(close_error);
        }
        if (watching) {
            watcher.done = 1;
            pthread_kill(watcher_thread, SIGINT);
            pthread_join(watcher_thread, NULL);
        }
        /* _destroy runs no callback: run those the close left queued first. */
        kafka_consumer_Consumer__execute_callbacks(consumer);
        kafka_consumer_KafkaConsumer_destroy(kafka_consumer);
        kafka_consumer_ConsumerRebalanceListener_destroy(listener);
        kafka_consumer_ConsumerHandle_destroy(handle);
    }
    kafka_common_serialization_StringDeserializer_destroy(key);
    kafka_common_serialization_StringDeserializer_destroy(value);
    if (error != NULL) {
        print_error("consumer failed", error);
        kafka_common_Error_destroy(error);
        return 1;
    }
    return 0;
}
