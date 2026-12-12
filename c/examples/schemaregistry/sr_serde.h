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
 * The Schema Registry serdes of the examples: a C API over libschemaregistry
 * (https://github.com/confluentinc/libschemaregistry), a C++ library, wrapped
 * in the C client's serializer and deserializer interfaces
 * (`kafka_common_serialization_Serializer_new_async`,
 * `kafka_common_serialization_Deserializer_new_async`). They play the role the
 * Rust examples' `Serializer` and `Deserializer` wrappers play around the
 * `schema-registry-client` crate.
 *
 * The serializer writes an `sr_user_t` in the Confluent wire format: a magic
 * byte, the id the registry assigned to the schema (registered under the
 * subject `<topic>-value` on first use), then the payload in the format's
 * encoding. The deserializer reads the schema id from that prefix, fetches the
 * schema from the registry and decodes the payload back into an `sr_user_t`.
 * The registry client caches schemas and ids, so only the first record of a
 * schema reaches the registry.
 *
 * Each serde reports synchronously, inside the call the client makes, since
 * libschemaregistry's calls block.
 */

#ifndef CONFLUENT_KAFKA_C_EXAMPLES_SR_SERDE_H
#define CONFLUENT_KAFKA_C_EXAMPLES_SR_SERDE_H

#include <stdint.h>

/* confluent_kafka.h has no `extern "C"` guard of its own. */
#ifdef __cplusplus
extern "C" {
#endif

#include "confluent_kafka.h"

/*
 * The `User` record of the examples, the same in every format:
 * `{name: string, favorite_number: long, favorite_color: string}`.
 */
typedef struct {
    char *name;
    int64_t favorite_number;
    char *favorite_color;
} sr_user_t;

/* Frees a user a deserializer delivered; NULL is a no-op. */
void sr_user_destroy(sr_user_t *user);

/* A Schema Registry client. */
typedef struct sr_client sr_client_t;

/* Creates a client of the registry at `url`; NULL and an owned error in
 * `*out_err` on failure. Freed with sr_client_destroy, after every serde made
 * from it. */
sr_client_t *sr_client_new(const char *url, kafka_common_Error_t **out_err);

void sr_client_destroy(sr_client_t *client);

/* The schema formats. */
typedef enum { SR_FORMAT_AVRO, SR_FORMAT_PROTOBUF, SR_FORMAT_JSON } sr_format_t;

/* A value serializer of `const sr_user_t *` records. */
typedef struct sr_serializer sr_serializer_t;

/*
 * Creates a serializer of the given format. `schema` is the Avro schema or
 * the JSON Schema of the records, registered on first use, and NULL for
 * Protobuf, whose schema is the `User` message's own descriptor:
 *
 *     syntax = "proto3";
 *     package io.confluent.examples;
 *     message User { string name = 1; int64 favorite_number = 2; string favorite_color = 3; }
 *
 * A JSON serializer validates each record against the schema. NULL and an
 * owned error in `*out_err` on failure.
 */
sr_serializer_t *sr_serializer_new(sr_client_t *client, sr_format_t format, const char *schema,
                                   kafka_common_Error_t **out_err);

/* Hands over the C client's handle, which a producer constructor consumes;
 * the serializer must outlive that producer. */
kafka_common_serialization_Serializer_t *sr_serializer_take_handle(sr_serializer_t *serializer);

/* Frees the serializer (and its handle unless it was taken); NULL is a no-op. */
void sr_serializer_destroy(sr_serializer_t *serializer);

/* A value deserializer delivering `sr_user_t *` records, owned by the caller
 * and freed with sr_user_destroy. */
typedef struct sr_deserializer sr_deserializer_t;

/* Creates a deserializer of the given format; a JSON one validates each
 * record against its schema. NULL and an owned error in `*out_err` on
 * failure. */
sr_deserializer_t *sr_deserializer_new(sr_client_t *client, sr_format_t format, kafka_common_Error_t **out_err);

/* Hands over the C client's handle, which a consumer constructor consumes;
 * the deserializer must outlive that consumer. */
kafka_common_serialization_Deserializer_t *sr_deserializer_take_handle(sr_deserializer_t *deserializer);

/* Frees the deserializer (and its handle unless it was taken); NULL is a no-op. */
void sr_deserializer_destroy(sr_deserializer_t *deserializer);

#ifdef __cplusplus
}
#endif

#endif
