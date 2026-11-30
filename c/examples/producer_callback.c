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

/* Shared by the delivery callbacks. They run on the thread that runs the
 * producer's queued callbacks (here the one calling `close`), so the first
 * delivery error is recorded here and checked once `close` has flushed every
 * outstanding record and invoked every callback. */
typedef struct {
    const kafka_producer_Producer_t *producer;
    /* The text of the first delivery error, freed with kafka_string_destroy. */
    char *first_delivery_error;
} delivery_state_t;

/* The `self` of one record's callback. */
typedef struct {
    int index;
    delivery_state_t *state;
} delivery_callback_t;

static void on_completion(void *self, const kafka_producer_RecordMetadata_t *metadata,
                          const kafka_common_Error_t *error, const kafka_CancellationToken_t *cancellation_token, int64_t callback_id) {
    (void)cancellation_token;
    delivery_callback_t *callback = self;
    /* Per the `Callback` contract, on failure `metadata` still points to a
     * placeholder with a -1 offset (and a -1 partition if none could be
     * resolved), so `error` must be checked first to tell success from
     * failure. */
    if (error != NULL) {
        char *text = kafka_common_Error_to_string(error);
        fprintf(stderr, "Failed to deliver record %d: %s\n", callback->index, text);
        if (callback->state->first_delivery_error == NULL) {
            callback->state->first_delivery_error = text;
        } else {
            kafka_string_destroy(text);
        }
    } else if (metadata != NULL) {
        printf("Delivered record %d to topic %s, partition %d at offset %" PRId64 "\n", callback->index,
               kafka_producer_RecordMetadata_topic(metadata), kafka_producer_RecordMetadata_partition(metadata),
               kafka_producer_RecordMetadata_offset(metadata));
    } else {
        fprintf(stderr, "Record %d completed with neither metadata nor error\n", callback->index);
    }
    /* The callback returned normally. */
    kafka_producer_Producer__set_callback_result(callback->state->producer, callback_id, NULL, NULL);
}

/* Returns the error that stopped the records, or NULL. */
static kafka_common_Error_t *produce_records(const kafka_producer_Producer_t *producer,
                                             delivery_callback_t callbacks[NUM_RECORDS]) {
    for (int i = 0; i < NUM_RECORDS; i++) {
        char key[32];
        char value[32];
        snprintf(key, sizeof key, "key-%d", i);
        snprintf(value, sizeof value, "value-%d", i);

        printf("Producing record: key=%s, value=%s\n", key, value);
        kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_with_key(TOPIC_NAME, key, value);

        /* The send consumes the callback handle, whatever its outcome. */
        kafka_producer_Callback_t *callback = kafka_producer_Callback_new(&callbacks[i], on_completion);
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_t *future =
            kafka_producer_Producer_send_with_callback(producer, record, callback, NULL, &error);
        kafka_producer_ProducerRecord_destroy(record);
        if (error != NULL) {
            return error;
        }
        /* The outcome arrives on the callback: the future is not needed. */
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
    /* The text of the failure reported, freed with kafka_string_destroy. */
    char *failure = NULL;
    kafka_producer_KafkaProducer_t *producer = create_kafka_producer(key, value, &error);
    if (error == NULL) {
        printf("Kafka producer created successfully.\n");
        const kafka_producer_Producer_t *view = kafka_producer_KafkaProducer__as_Producer(producer);
        delivery_state_t state = {view, NULL};
        delivery_callback_t callbacks[NUM_RECORDS];
        for (int i = 0; i < NUM_RECORDS; i++) {
            callbacks[i] = (delivery_callback_t){i, &state};
        }

        error = produce_records(view, callbacks);
        kafka_common_Error_t *close_error = NULL;
        kafka_producer_Producer_close(view, NULL, &close_error);
        /* _destroy runs no callback: run those the close left queued first. */
        kafka_producer_Producer__execute_callbacks(view);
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
