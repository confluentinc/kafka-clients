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
 * Consumes the JSON records `json_schema_producer` writes, validating them
 * against the JSON Schema fetched from Confluent Schema Registry through
 * libschemaregistry.
 *
 * The registry deserializer is wrapped in an implementation of the C client's
 * deserializer interface (sr_serde.h), so `poll` returns decoded records, an
 * `sr_user_t` each, like any other deserializer. The deserializer takes the
 * schema id from the payload prefix, fetches that schema from the registry,
 * validates the JSON against it and maps it onto `sr_user_t`. Only the first
 * record of each schema reaches the registry: the registry client caches the
 * schema by id, so every later call completes without a network round trip.
 */

#include <inttypes.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>

#include "confluent_kafka.h"
#include "debug_string.h"
#include "sr_serde.h"

#define TOPIC_NAME "json-users"
#define GROUP_ID "json-users-group"

static const char *bootstrap_servers(void) {
    const char *servers = getenv("KAFKA_BOOTSTRAP_SERVERS");
    return servers != NULL ? servers : "localhost:9092";
}

static const char *schema_registry_url(void) {
    const char *url = getenv("SCHEMA_REGISTRY_URL");
    return url != NULL ? url : "http://localhost:8081";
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

/* Prints "<what> failed: <error>" and frees the error. */
static int report_failure(const char *what, kafka_common_Error_t *error) {
    char *text = kafka_common_Error_to_string(error);
    fprintf(stderr, "%s failed: %s\n", what, text);
    kafka_string_destroy(text);
    kafka_common_Error_destroy(error);
    return 1;
}

static kafka_consumer_KafkaConsumer_t *create_kafka_consumer(kafka_common_serialization_StringDeserializer_t *key,
                                                             sr_deserializer_t *value, kafka_common_Error_t **error) {
    char id[64];
    client_id(id, sizeof id);
    /* The map borrows the strings; ConsumerConfig_new copies them. */
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, "bootstrap.servers", (void *)bootstrap_servers());
    kafka_Map_put(props, "group.id", GROUP_ID);
    /* A new group starts from the beginning of the topic, so the records
     * `json_schema_producer` wrote before this consumer joined are read too. */
    kafka_Map_put(props, "auto.offset.reset", "earliest");
    kafka_Map_put(props, "group.protocol", "consumer");
    kafka_Map_put(props, "client.id", id);

    printf("Kafka consumer properties: {\"bootstrap.servers\": ");
    print_debug_string(bootstrap_servers());
    printf(", \"group.id\": \"%s\", \"auto.offset.reset\": "
           "\"earliest\", \"group.protocol\": \"consumer\", \"client.id\": \"%s\"}\n",
           GROUP_ID, id);

    kafka_consumer_ConsumerConfig_t *config = kafka_consumer_ConsumerConfig_new(props, error);
    kafka_Map_destroy(props);
    if (*error != NULL) {
        return NULL;
    }
    /* The consumer consumes the value deserializer's handle. */
    kafka_consumer_KafkaConsumer_t *consumer = kafka_consumer_KafkaConsumer_new(
        config, kafka_common_serialization_StringDeserializer__as_Deserializer(key),
        sr_deserializer_take_handle(value), error);
    kafka_consumer_ConsumerConfig_destroy(config);
    return consumer;
}

/* Waits for Ctrl-C, which main blocks in every thread, then wakes the
 * consumer: its `poll` fails with a `WakeupError` and the loop ends. */
static void *wake_on_interrupt(void *arg) {
    kafka_consumer_ConsumerHandle_t *handle = arg;
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    int signal_number;
    if (sigwait(&signals, &signal_number) == 0) {
        kafka_consumer_ConsumerHandle_wakeup(handle);
    }
    return NULL;
}

/* Returns the error that ended the loop, or NULL. */
static kafka_common_Error_t *consume_loop(kafka_consumer_Consumer_t *consumer) {
    for (;;) {
        /* The value deserializer decodes every record inside `poll`. */
        kafka_common_Error_t *error = NULL;
        kafka_consumer_ConsumerRecords_t *records = kafka_consumer_Consumer_poll(consumer, 30000, NULL, &error);
        if (error != NULL) {
            if (kafka_common_Error_is_retriable_error(error)) {
                char *text = kafka_common_Error_to_string(error);
                fprintf(stderr, "transient poll error, retrying: %s\n", text);
                kafka_string_destroy(text);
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
            kafka_consumer_ConsumerRecords_destroy(records);
            printf("No records consumed in this poll interval.\n");
            return NULL;
        }

        kafka_List_t *list = kafka_consumer_ConsumerRecords_records_with_topic(records, TOPIC_NAME);
        for (int32_t i = 0; i < kafka_List_size(list); i++) {
            const kafka_consumer_ConsumerRecord_t *record = kafka_List_get(list, i);
            /* Both values are the C side's: the key a `char *` of the string
             * deserializer, the value an `sr_user_t *` of the shim. */
            char *key = kafka_consumer_ConsumerRecord_key(record);
            sr_user_t *user = kafka_consumer_ConsumerRecord_value(record);
            if (user == NULL) {
                printf("Consumed tombstone: key=");
                print_debug_optional(key);
                printf("\n");
            } else {
                printf("Consumed record: key=");
                print_debug_optional(key);
                printf(", user %s likes %s and %" PRId64 " (partition %d, offset %" PRId64 ")\n",
                       user->name, user->favorite_color, user->favorite_number,
                       kafka_consumer_ConsumerRecord_partition(record), kafka_consumer_ConsumerRecord_offset(record));
            }
            kafka_string_destroy(key);
            sr_user_destroy(user);
        }
        kafka_List_destroy(list);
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
    /* Ctrl-C is taken by wake_on_interrupt alone: blocked here, before any
     * thread starts, so every thread inherits the mask. */
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    pthread_sigmask(SIG_BLOCK, &signals, NULL);

    kafka_common_Error_t *error = NULL;
    sr_client_t *registry = sr_client_new(schema_registry_url(), &error);
    if (error != NULL) {
        return report_failure("json schema consumer", error);
    }
    sr_deserializer_t *value = sr_deserializer_new(registry, SR_FORMAT_JSON, &error);
    if (error != NULL) {
        sr_client_destroy(registry);
        return report_failure("json schema consumer", error);
    }
    printf("Schema Registry client created for %s.\n", schema_registry_url());

    kafka_common_serialization_StringDeserializer_t *key = kafka_common_serialization_StringDeserializer_new();
    kafka_consumer_KafkaConsumer_t *kafka_consumer = create_kafka_consumer(key, value, &error);
    if (error == NULL) {
        printf("Kafka consumer created successfully.\n");
        kafka_consumer_Consumer_t *consumer = kafka_consumer_KafkaConsumer__as_Consumer(kafka_consumer);
        kafka_List_t *topics = kafka_List_new();
        kafka_List_add(topics, TOPIC_NAME);
        kafka_consumer_Consumer_subscribe_with_topics(consumer, topics, NULL, &error);
        kafka_List_destroy(topics);
        if (error == NULL) {
            printf("Subscribed to topic: %s\n", TOPIC_NAME);

            /* The handle wakes the consumer from another thread; the thread
             * is left blocked in sigwait when the program ends. */
            kafka_consumer_ConsumerHandle_t *handle = kafka_consumer_Consumer_handle(consumer);
            pthread_t waker;
            if (pthread_create(&waker, NULL, wake_on_interrupt, handle) == 0) {
                pthread_detach(waker);
            }

            error = consume_loop(consumer);
            /* The first error is the one reported; closing still runs. */
            kafka_common_Error_t *close_error = NULL;
            kafka_consumer_Consumer_close(consumer, NULL, &close_error);
            if (error == NULL) {
                error = close_error;
            } else {
                kafka_common_Error_destroy(close_error);
            }
        }
        /* _destroy runs no callback: run those the close left queued first. */
        kafka_consumer_Consumer__execute_callbacks(
            kafka_consumer_KafkaConsumer__as_Consumer(kafka_consumer));
        kafka_consumer_KafkaConsumer_destroy(kafka_consumer);
    }
    /* After the consumer, which used them. */
    kafka_common_serialization_StringDeserializer_destroy(key);
    sr_deserializer_destroy(value);
    sr_client_destroy(registry);
    return error != NULL ? report_failure("json schema consumer", error) : 0;
}
