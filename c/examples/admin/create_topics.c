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
 * Creates topics with `kafka_admin_Admin_create_topics_with_options`.
 *
 * Each topic takes an optional partition count and replication factor; a
 * missing one uses the broker's default (`num.partitions`,
 * `default.replication.factor`). With `--validate-only` the broker checks the
 * request without creating anything.
 *
 *     admin_create_topics orders:3:1 payments
 *
 * Unlike the Rust example, a partition count or replication factor below -1 is
 * not sent: the C API reads every negative value as the broker default, where
 * the Rust example sends the value and the broker rejects it. The example
 * refuses such a topic itself, with no client error class, still creates the
 * others, and exits with code 1.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_create_topics [-X key=value]... [--validate-only] <topic>[:partitions[:replication_factor]]...";

/* A topic of the command line: the `NewTopic` to send or, when its partition
 * count or replication factor is below -1, which the C API cannot send (it
 * reads every negative value as the broker default, where the Rust example
 * sends the value and the broker rejects it), the topic's name and which of the
 * two is out of range. */
typedef struct {
    kafka_admin_NewTopic_t *topic;
    char *name;
    const char *unsendable;
} topic_spec_t;

/* Parses `<topic>[:partitions[:replication_factor]]`. */
static int new_topic(const char *spec, topic_spec_t *out) {
    char *copy = admin_format("%s", spec);
    char *parts[4] = {NULL};
    size_t count = 0;
    for (char *at = copy, *end;; at = end + 1) {
        end = strchr(at, ':');
        if (end != NULL) {
            *end = '\0';
        }
        if (count < 4) {
            parts[count] = at;
        }
        count++;
        if (end == NULL) {
            break;
        }
    }
    /* -1 asks for the broker's default. */
    int32_t num_partitions = -1;
    int16_t replication_factor = -1;
    int status = 0;
    if (count > 1) {
        status = admin_parse_i32("partition count", parts[1], &num_partitions);
    }
    if (status == 0 && count > 2) {
        status = admin_parse_i16("replication factor", parts[2], &replication_factor);
    }
    if (status == 0 && (parts[0][0] == '\0' || count > 3)) {
        char *quoted = admin_debug_string(spec);
        status = admin_usage("invalid topic spec %s", quoted);
        free(quoted);
    }
    if (status == 0) {
        *out = (topic_spec_t){NULL, NULL, NULL};
        if (num_partitions < -1) {
            out->unsendable = "partition count";
        } else if (replication_factor < -1) {
            out->unsendable = "replication factor";
        }
        if (out->unsendable != NULL) {
            out->name = admin_format("%s", parts[0]);
        } else {
            out->topic = kafka_admin_NewTopic_with_num_partitions_replication_factor(parts[0], num_partitions,
                                                                                     replication_factor);
        }
    }
    free(copy);
    return status;
}

/* Frees the first `count` topics of the command line and the list of those
 * sent, which borrows them. */
static void destroy_topics(topic_spec_t *topics, size_t count, kafka_List_t *new_topics) {
    for (size_t i = 0; i < count; i++) {
        if (topics[i].topic != NULL) {
            kafka_admin_NewTopic_destroy(topics[i].topic);
        }
        free(topics[i].name);
    }
    free(topics);
    kafka_List_destroy(new_topics);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool validate_only;
    char **specs;
    size_t count;
    if (admin_args_flag(args, "validate-only", &validate_only) != 0 ||
        admin_args_positional(args, &specs, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no topic given");
    }

    topic_spec_t *topics = calloc(count, sizeof *topics);
    if (topics == NULL) {
        abort();
    }
    kafka_List_t *new_topics = kafka_List_new();
    int status = 0;
    for (size_t i = 0; i < count && status == 0; i++) {
        status = new_topic(specs[i], &topics[i]);
        if (status == 0 && topics[i].topic != NULL) {
            kafka_List_add(new_topics, topics[i].topic);
        }
    }
    if (status != 0) {
        destroy_topics(topics, count, new_topics);
        return ADMIN_STOP;
    }

    kafka_admin_CreateTopicsOptions_t *options = kafka_admin_CreateTopicsOptions_new();
    kafka_admin_CreateTopicsOptions_set_validate_only(options, validate_only);
    /* The call returns at once; each topic's outcome arrives on its own future. */
    kafka_admin_CreateTopicsResult_t *result = kafka_admin_Admin_create_topics_with_options(admin, new_topics, options);
    kafka_admin_CreateTopicsOptions_destroy(options);
    kafka_Map_t *values = kafka_admin_CreateTopicsResult_values(result);
    const char *verb = validate_only ? "validated" : "created";
    for (size_t i = 0; i < count; i++) {
        kafka_common_Error_t *error = NULL;
        if (topics[i].topic == NULL) {
            admin_refuse("Failed to create topic %s: a %s below -1 cannot be passed to the C API, which reads a "
                         "negative value as the broker default",
                         topics[i].name, topics[i].unsendable);
            continue;
        }
        const char *name = kafka_admin_NewTopic_name(topics[i].topic);
        kafka_common_KafkaFuture_get(kafka_Map_get(values, (void *)name), NULL, &error);
        if (error != NULL) {
            admin_fail(error, "Failed to create topic %s", name);
            kafka_common_Error_destroy(error);
            continue;
        }
        /* The broker also returns what it created: these refinements of the
         * topic's future fail on their own when it withholds them, for example
         * from a caller without `DESCRIBE_CONFIGS` on the topic, which is still
         * created. */
        kafka_common_KafkaFuture_t *topic_id_future = kafka_admin_CreateTopicsResult_topic_id(result, name);
        kafka_common_KafkaFuture_t *partitions_future = kafka_admin_CreateTopicsResult_num_partitions(result, name);
        kafka_common_KafkaFuture_t *replication_future = kafka_admin_CreateTopicsResult_replication_factor(result, name);
        const kafka_common_Uuid_t *topic_id = kafka_common_KafkaFuture_get(topic_id_future, NULL, &error);
        const int32_t *num_partitions = NULL;
        const int32_t *replication_factor = NULL;
        if (error == NULL) {
            num_partitions = kafka_common_KafkaFuture_get(partitions_future, NULL, &error);
        }
        if (error == NULL) {
            replication_factor = kafka_common_KafkaFuture_get(replication_future, NULL, &error);
        }
        if (error == NULL) {
            printf("Topic %s %s: id %s, %d partitions, replication factor %d\n", name, verb,
                   admin_owned(kafka_common_Uuid_to_string(topic_id)), *num_partitions, *replication_factor);
        } else {
            char *description = admin_describe(error);
            printf("Topic %s %s; its details were not returned: %s\n", name, verb, description);
            free(description);
            kafka_common_Error_destroy(error);
        }
        kafka_common_KafkaFuture_destroy(topic_id_future);
        kafka_common_KafkaFuture_destroy(partitions_future);
        kafka_common_KafkaFuture_destroy(replication_future);
    }
    kafka_Map_destroy(values);
    kafka_admin_CreateTopicsResult_destroy(result);
    destroy_topics(topics, count, new_topics);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
