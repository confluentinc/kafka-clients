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
 * Produces ten records synchronously: each `send` is followed by a wait on
 * the record's future, so the next record is sent only once the broker has
 * acknowledged the previous one.
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#include "confluent_kafka.h"
#include "debug_string.h"

#define TOPIC_NAME "my-topic"
#define NUM_RECORDS 10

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
    kafka_Map_put(props, "client.id", id);

    printf("Kafka producer properties: {\"bootstrap.servers\": ");
    print_debug_string(bootstrap_servers());
    printf(", \"client.id\": \"%s\"}\n", id);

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

/* Returns the error that stopped the records, or NULL. */
static kafka_common_Error_t *produce_records(const kafka_producer_Producer_t *producer) {
    for (int i = 0; i < NUM_RECORDS; i++) {
        char key[32];
        char value[32];
        snprintf(key, sizeof key, "key-%d", i);
        snprintf(value, sizeof value, "value-%d", i);

        printf("Producing record: key=%s, value=%s\n", key, value);
        kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_with_key(TOPIC_NAME, key, value);

        /* Synchronous produce: `send` returns a future for the record's
         * delivery, and `kafka_common_KafkaFuture_get` blocks until the broker
         * has acknowledged it (or the delivery has failed) before the next
         * record is sent. */
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_t *future = kafka_producer_Producer_send(producer, record, NULL, &error);
        kafka_producer_ProducerRecord_destroy(record);
        if (error != NULL) {
            return error;
        }
        const kafka_producer_RecordMetadata_t *metadata = kafka_common_KafkaFuture_get(future, NULL, &error);
        if (error != NULL) {
            char *text = kafka_common_Error_to_string(error);
            fprintf(stderr, "Failed to deliver record %d: %s\n", i, text);
            kafka_string_destroy(text);
            kafka_common_KafkaFuture_destroy(future);
            return error;
        }
        printf("Delivered record %d to topic %s, partition %d at offset %" PRId64 "\n", i,
               kafka_producer_RecordMetadata_topic(metadata), kafka_producer_RecordMetadata_partition(metadata),
               kafka_producer_RecordMetadata_offset(metadata));
        kafka_common_KafkaFuture_destroy(future);
    }
    return NULL;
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
        error = produce_records(view);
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
        char *text = kafka_common_Error_to_string(error);
        fprintf(stderr, "producer failed: %s\n", text);
        kafka_string_destroy(text);
        kafka_common_Error_destroy(error);
        return 1;
    }
    return 0;
}
