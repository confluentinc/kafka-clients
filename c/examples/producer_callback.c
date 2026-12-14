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
 * Produces ten records asynchronously: each `send_with_callback` returns at
 * once, and the record's delivery callback reports its outcome. The producer
 * queues the callbacks, and `kafka_producer_Producer_close` runs them on the
 * calling thread while it waits for the outstanding records.
 */

#include <inttypes.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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

/* Shared by the delivery callbacks, as their `self`. The producer calls the
 * callback itself, where the record completes, as Java does: on its I/O
 * thread, or inside `send` for a record that fails there. So the first
 * delivery error is recorded under a lock, and checked once `close` returned,
 * which is after every callback. */
typedef struct {
    pthread_mutex_t lock;
    /* The text of the first delivery error, freed with kafka_string_destroy. */
    char *first_delivery_error;
} delivery_state_t;

/* The callback of every record: it is complete when it returns, so it must be
 * fast and must not block the thread that sends the others. The record's
 * index comes back in the opaque pointer the record was given. A callback
 * that fails itself would store an error in `*out_err`, which the producer
 * logs and frees (a `send` that ran the callback fails with it instead); this
 * one never does. */
static void on_completion(void *self, const kafka_producer_RecordMetadata_t *metadata,
                          const kafka_common_Error_t *error, kafka_common_Error_t **out_err) {
    (void)out_err;
    delivery_state_t *state = self;
    int index = metadata != NULL ? (int)(intptr_t)kafka_producer_RecordMetadata__opaque(metadata) : -1;
    /* Per the `Callback` contract, on failure `metadata` still points to a
     * placeholder with a -1 offset (and a -1 partition if none could be
     * resolved), so `error` must be checked first to tell success from
     * failure. */
    if (error != NULL) {
        char *text = kafka_common_Error_to_string(error);
        fprintf(stderr, "Failed to deliver record %d: %s\n", index, text);
        pthread_mutex_lock(&state->lock);
        if (state->first_delivery_error == NULL) {
            state->first_delivery_error = text;
            text = NULL;
        }
        pthread_mutex_unlock(&state->lock);
        kafka_string_destroy(text);
    } else if (metadata != NULL) {
        printf("Delivered record %d to topic %s, partition %d at offset %" PRId64 "\n", index,
               kafka_producer_RecordMetadata_topic(metadata), kafka_producer_RecordMetadata_partition(metadata),
               kafka_producer_RecordMetadata_offset(metadata));
    } else {
        fprintf(stderr, "Record %d completed with neither metadata nor error\n", index);
    }
}

/* Returns the error that stopped the records, or NULL. */
static kafka_common_Error_t *produce_records(const kafka_producer_Producer_t *producer, delivery_state_t *state) {
    /* One callback serves every record, as one Java `Callback` object may: a
     * send does not consume the handle. */
    kafka_producer_Callback_t *callback = kafka_producer_Callback_new(state, on_completion);
    kafka_common_Error_t *error = NULL;
    for (int i = 0; i < NUM_RECORDS && error == NULL; i++) {
        char key[32];
        char value[32];
        snprintf(key, sizeof key, "key-%d", i);
        snprintf(value, sizeof value, "value-%d", i);

        printf("Producing record: key=%s, value=%s\n", key, value);
        kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_with_key(TOPIC_NAME, key, value);
        /* What the callback receives back for this record. */
        kafka_producer_ProducerRecord__set_opaque(record, (void *)(intptr_t)i);

        kafka_common_KafkaFuture_t *future =
            kafka_producer_Producer_send_with_callback(producer, record, callback, NULL, &error);
        kafka_producer_ProducerRecord_destroy(record);
        /* The outcome arrives on the callback: the future is not needed. */
        kafka_common_KafkaFuture_destroy(future);
    }
    /* The records in flight keep what they need of the callback. */
    kafka_producer_Callback_destroy(callback);
    return error;
}

int main(void) {
    /* Line-buffered even when piped, as Rust's stdout is. */
    setvbuf(stdout, NULL, _IOLBF, 0);
    kafka_common_serialization_StringSerializer_t *key = kafka_common_serialization_StringSerializer_new();
    kafka_common_serialization_StringSerializer_t *value = kafka_common_serialization_StringSerializer_new();
    kafka_common_Error_t *error = NULL;
    /* The text of the failure reported, freed with kafka_string_destroy. */
    char *failure = NULL;
    kafka_producer_KafkaProducer_t *producer = create_kafka_producer(key, value, &error);
    if (error == NULL) {
        printf("Kafka producer created successfully.\n");
        const kafka_producer_Producer_t *view = kafka_producer_KafkaProducer__as_Producer(producer);
        delivery_state_t state = {PTHREAD_MUTEX_INITIALIZER, NULL};

        error = produce_records(view, &state);
        kafka_common_Error_t *close_error = NULL;
        kafka_producer_Producer_close(view, NULL, &close_error);
        kafka_producer_KafkaProducer_destroy(producer);
        /* The first failure is the one reported: the send, then a delivery,
         * then the close. */
        if (error == NULL && state.first_delivery_error != NULL) {
            failure = state.first_delivery_error;
        } else {
            kafka_string_destroy(state.first_delivery_error);
        }
        if (error == NULL && failure == NULL) {
            error = close_error;
        } else {
            kafka_common_Error_destroy(close_error);
        }
    }
    kafka_common_serialization_StringSerializer_destroy(key);
    kafka_common_serialization_StringSerializer_destroy(value);
    if (error != NULL) {
        failure = kafka_common_Error_to_string(error);
        kafka_common_Error_destroy(error);
    }
    if (failure != NULL) {
        fprintf(stderr, "producer failed: %s\n", failure);
        kafka_string_destroy(failure);
        return 1;
    }
    return 0;
}
