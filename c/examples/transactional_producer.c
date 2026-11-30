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
 * Produces a batch of records in a single transaction.
 *
 * Error handling follows the KIP-1050 error categories.
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#include "confluent_kafka.h"
#include "debug_string.h"

#define TOPIC_NAME "my-topic"
#define TRANSACTIONAL_ID "my-transactional-id"
#define NUM_RECORDS 100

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

static kafka_producer_KafkaProducer_t *create_kafka_producer(kafka_common_serialization_StringSerializer_t *key,
                                                             kafka_common_serialization_StringSerializer_t *value,
                                                             kafka_common_Error_t **error) {
    char id[64];
    client_id(id, sizeof id);
    /* The map borrows the strings; ProducerConfig_new copies them. */
    kafka_Map_t *props = kafka_Map_new();
    kafka_Map_put(props, "bootstrap.servers", (void *)bootstrap_servers());
    /* Enables transactions and idempotence; must be unique per producer instance. */
    kafka_Map_put(props, "transactional.id", TRANSACTIONAL_ID);
    kafka_Map_put(props, "client.id", id);

    printf("Kafka producer properties: {\"bootstrap.servers\": ");
    print_debug_string(bootstrap_servers());
    printf(", \"transactional.id\": \"%s\", "
           "\"client.id\": \"%s\"}\n",
           TRANSACTIONAL_ID, id);

    kafka_producer_ProducerConfig_t *config = kafka_producer_ProducerConfig_new(props, error);
    kafka_Map_destroy(props);
    if (*error != NULL) {
        return NULL;
    }
    kafka_producer_KafkaProducer_t *producer =
        kafka_producer_KafkaProducer_new(config, kafka_common_serialization_StringSerializer__as_Serializer(key),
                                         kafka_common_serialization_StringSerializer__as_Serializer(value), error);
    kafka_producer_ProducerConfig_destroy(config);
    return producer;
}

static void print_error(const char *prefix, const kafka_common_Error_t *error) {
    char *text = kafka_common_Error_to_string(error);
    fprintf(stderr, "%s: %s\n", prefix, text);
    kafka_string_destroy(text);
}

/* Returns the error that ended the transaction, or NULL once it is committed. */
static kafka_common_Error_t *produce_in_transaction(const kafka_producer_Producer_t *producer) {
    kafka_common_Error_t *error = NULL;
    kafka_producer_Producer_begin_transaction(producer, NULL, &error);
    if (error != NULL) {
        return error;
    }
    printf("Transaction begun.\n");

    for (int i = 0; i < NUM_RECORDS; i++) {
        char key[32];
        char value[32];
        snprintf(key, sizeof key, "key-%d", i);
        snprintf(value, sizeof value, "value-%d", i);

        printf("Producing record: key=%s, value=%s\n", key, value);
        kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_with_key(TOPIC_NAME, key, value);
        /* The future is not waited on: `commit_transaction` fails if any send failed. */
        kafka_common_KafkaFuture_t *future = kafka_producer_Producer_send(producer, record, NULL, &error);
        kafka_producer_ProducerRecord_destroy(record);
        if (error != NULL) {
            return error;
        }
        kafka_common_KafkaFuture_destroy(future);
    }
    printf("Sent %d records, committing the transaction.\n", NUM_RECORDS);

    kafka_producer_Producer_commit_transaction(producer, NULL, &error);
    return error;
}

static kafka_common_Error_t *produce_transactionally(const kafka_producer_Producer_t *producer) {
    kafka_common_Error_t *error = NULL;
    kafka_producer_Producer_init_transactions(producer, NULL, &error);
    if (error != NULL) {
        return error;
    }
    printf("Transactions initialized for transactional.id=%s\n", TRANSACTIONAL_ID);

    error = produce_in_transaction(producer);
    /* Abortable: abort so the caller may retry. A failed abort replaces `error`. */
    if (error != NULL && kafka_common_Error_is_transaction_abortable_error(error)) {
        print_error("Aborting transaction", error);
        kafka_common_Error_t *abort_error = NULL;
        kafka_producer_Producer_abort_transaction(producer, NULL, &abort_error);
        if (abort_error != NULL) {
            kafka_common_Error_destroy(error);
            error = abort_error;
        }
    }

    if (error == NULL) {
        printf("Committed a transaction of %d records to topic %s\n", NUM_RECORDS, TOPIC_NAME);
    } else if (kafka_common_Error_is_invalid_configuration_error(error)) {
        /* Fatal: fix the configuration before restarting. */
        print_error("Invalid configuration, shutting down", error);
    } else if (kafka_common_Error_is_application_recoverable_error(error)) {
        /* Recoverable by closing this producer and creating a new one. */
        print_error("Application-recoverable error, closing the producer", error);
    } else if (kafka_common_Error_is_kafka_error(error)) {
        /* Includes a timed-out commit: it may still complete on the broker, so
         * retry it or close the producer, never abort. */
        print_error("Kafka error, closing the producer", error);
    } else {
        print_error("Unhandled error", error);
    }
    return error;
}

int main(void) {
    /* Line-buffered even when piped, as Rust's stdout is. */
    setvbuf(stdout, NULL, _IOLBF, 0);
    kafka_common_serialization_StringSerializer_t *key = kafka_common_serialization_StringSerializer_new();
    kafka_common_serialization_StringSerializer_t *value = kafka_common_serialization_StringSerializer_new();
    kafka_common_Error_t *error = NULL;
    kafka_producer_KafkaProducer_t *producer = create_kafka_producer(key, value, &error);
    if (error == NULL) {
        printf("Kafka producer created successfully.\n");
        const kafka_producer_Producer_t *view = kafka_producer_KafkaProducer__as_Producer(producer);
        error = produce_transactionally(view);
        /* The first error is the one reported; closing still runs. */
        kafka_common_Error_t *close_error = NULL;
        kafka_producer_Producer_close(view, NULL, &close_error);
        if (error == NULL) {
            error = close_error;
        } else {
            kafka_common_Error_destroy(close_error);
        }
        /* _destroy runs no callback: run those the close left queued first. */
        kafka_producer_Producer__execute_callbacks(view);
        kafka_producer_KafkaProducer_destroy(producer);
    }
    kafka_common_serialization_StringSerializer_destroy(key);
    kafka_common_serialization_StringSerializer_destroy(value);
    if (error != NULL) {
        print_error("transactional producer failed", error);
        kafka_common_Error_destroy(error);
        return 1;
    }
    return 0;
}
