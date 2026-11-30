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
 * Produces JSON records whose JSON Schema lives in Confluent Schema Registry,
 * using libschemaregistry for the registry round trip.
 *
 * The registry serializer is wrapped in an implementation of the C client's
 * serializer interface (sr_serde.h), so the producer takes the record itself,
 * an `sr_user_t`, as its value and serializes it inside `send`, like any other
 * serializer.
 *
 * JSON carries no schema of its own, so the serializer validates each record
 * against the schema before writing it: a record that does not fit fails in
 * `send`, before it reaches the broker. Only the first record reaches the
 * registry: the registry client caches the schema id, so every later call
 * completes without a network round trip.
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#include "confluent_kafka.h"
#include "debug_string.h"
#include "sr_serde.h"

#define TOPIC_NAME "json-users"
#define NUM_RECORDS 10

static const char *const COLORS[] = {"red", "green", "blue"};

/* The JSON Schema of the record values. The serializer registers it under
 * the subject `json-users-value` the first time it is used. */
static const char USER_SCHEMA[] = "{\n"
                                  "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n"
                                  "  \"title\": \"User\",\n"
                                  "  \"type\": \"object\",\n"
                                  "  \"properties\": {\n"
                                  "    \"name\": {\"type\": \"string\"},\n"
                                  "    \"favorite_number\": {\"type\": \"integer\"},\n"
                                  "    \"favorite_color\": {\"type\": \"string\"}\n"
                                  "  },\n"
                                  "  \"required\": [\"name\", \"favorite_number\", \"favorite_color\"],\n"
                                  "  \"additionalProperties\": false\n"
                                  "}";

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

static kafka_producer_KafkaProducer_t *create_kafka_producer(kafka_common_serialization_StringSerializer_t *key,
                                                             sr_serializer_t *value, kafka_common_Error_t **error) {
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
    /* The producer consumes the value serializer's handle. */
    kafka_producer_KafkaProducer_t *producer = kafka_producer_KafkaProducer_new(
        config, kafka_common_serialization_StringSerializer__as_Serializer(key), sr_serializer_take_handle(value), error);
    kafka_producer_ProducerConfig_destroy(config);
    return producer;
}

/* Returns the error that stopped the records, or NULL. */
static kafka_common_Error_t *produce_records(const kafka_producer_Producer_t *producer) {
    for (int i = 0; i < NUM_RECORDS; i++) {
        char name[32];
        snprintf(name, sizeof name, "user-%d", i);
        sr_user_t user = {name, i, (char *)COLORS[i % 3]};
        printf("Producing record: key=%s, value=User { name: \"%s\", favorite_number: %" PRId64
               ", favorite_color: \"%s\" }\n",
               user.name, user.name, user.favorite_number, user.favorite_color);
        /* The value serializer validates and encodes `user` inside `send`. The first
         * record registers the schema; later ones find its id in the client's
         * cache. */
        kafka_producer_ProducerRecord_t *record = kafka_producer_ProducerRecord_with_key(TOPIC_NAME, user.name, &user);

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
        if (error == NULL) {
            printf("Delivered record %d to topic %s, partition %d at offset %" PRId64 "\n", i,
                   kafka_producer_RecordMetadata_topic(metadata), kafka_producer_RecordMetadata_partition(metadata),
                   kafka_producer_RecordMetadata_offset(metadata));
        }
        kafka_common_KafkaFuture_destroy(future);
        if (error != NULL) {
            return error;
        }
    }
    return NULL;
}

int main(void) {
    /* Line-buffered even when piped, as Rust's stdout is. */
    setvbuf(stdout, NULL, _IOLBF, 0);
    kafka_common_Error_t *error = NULL;
    sr_client_t *registry = sr_client_new(schema_registry_url(), &error);
    if (error != NULL) {
        return report_failure("json schema producer", error);
    }
    sr_serializer_t *value = sr_serializer_new(registry, SR_FORMAT_JSON, USER_SCHEMA, &error);
    if (error != NULL) {
        sr_client_destroy(registry);
        return report_failure("json schema producer", error);
    }
    printf("Schema Registry client created for %s.\n", schema_registry_url());

    kafka_common_serialization_StringSerializer_t *key = kafka_common_serialization_StringSerializer_new();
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
    /* After the producer, which used them. */
    kafka_common_serialization_StringSerializer_destroy(key);
    sr_serializer_destroy(value);
    sr_client_destroy(registry);
    return error != NULL ? report_failure("json schema producer", error) : 0;
}
