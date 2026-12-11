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
 * Describes the log directories of brokers with `kafka_admin_Admin_describe_log_dirs`:
 * per directory its total and usable bytes and, per replica it holds, the
 * replica's size and offset lag. A future replica is one the broker is moving
 * into that directory.
 *
 *     admin_describe_log_dirs 0 1 2
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_log_dirs [-X key=value]... <broker_id>...";

/* A byte count, or `unknown` for -1. */
static const char *bytes(int64_t value, char *buffer, size_t size) {
    if (value < 0) {
        return "unknown";
    }
    snprintf(buffer, size, "%" PRId64, value);
    return buffer;
}

static void describe(int32_t broker, const kafka_Map_t *descriptions) {
    /* Sorted by log-dir path. */
    printf("Broker %d: %d log dirs\n", broker, kafka_Map_size(descriptions));
    for (int32_t i = 0; i < kafka_Map_size(descriptions); i++) {
        const char *dir = kafka_Map_key(descriptions, i);
        const kafka_admin_LogDirDescription_t *description = kafka_Map_value(descriptions, i);
        const kafka_common_Error_t *error = kafka_admin_LogDirDescription_error(description);
        if (error != NULL) {
            admin_fail(error, "Failed to describe log dir %s of broker %d", dir, broker);
            continue;
        }
        char total[32];
        char usable[32];
        printf("  log dir %s: total %s bytes, usable %s bytes%s\n", dir,
               bytes(kafka_admin_LogDirDescription_total_bytes(description), total, sizeof total),
               bytes(kafka_admin_LogDirDescription_usable_bytes(description), usable, sizeof usable),
               kafka_admin_LogDirDescription_is_cordoned(description) ? ", cordoned" : "");
        /* Ordered by topic, then partition. */
        kafka_Map_t *replicas = kafka_admin_LogDirDescription_replica_infos(description);
        for (int32_t j = 0; j < kafka_Map_size(replicas); j++) {
            const kafka_admin_ReplicaInfo_t *info = kafka_Map_value(replicas, j);
            printf("    replica %s: size %" PRId64 ", offset lag %" PRId64 "%s\n",
                   admin_owned(kafka_common_TopicPartition_to_string(kafka_Map_key(replicas, j))),
                   kafka_admin_ReplicaInfo_size(info), kafka_admin_ReplicaInfo_offset_lag(info),
                   kafka_admin_ReplicaInfo_is_future(info) ? ", future" : "");
        }
        kafka_Map_destroy(replicas);
    }
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no broker given");
    }
    int32_t *brokers = calloc(count, sizeof *brokers);
    size_t broker_count = 0;
    for (size_t i = 0; i < count; i++) {
        int32_t broker;
        if (admin_parse_i32("broker id", positional[i], &broker) != 0) {
            free(brokers);
            return ADMIN_STOP;
        }
        bool seen = false;
        for (size_t j = 0; j < broker_count; j++) {
            seen = seen || brokers[j] == broker;
        }
        if (!seen) {
            brokers[broker_count++] = broker;
        }
    }

    kafka_List_t *ids = kafka_List_new();
    for (size_t i = 0; i < broker_count; i++) {
        kafka_List_add(ids, &brokers[i]);
    }
    kafka_admin_DescribeLogDirsResult_t *result = kafka_admin_Admin_describe_log_dirs(admin, ids);
    kafka_List_destroy(ids);
    kafka_Map_t *futures = kafka_admin_DescribeLogDirsResult_descriptions(result);
    for (size_t i = 0; i < broker_count; i++) {
        kafka_common_Error_t *error = NULL;
        const kafka_Map_t *descriptions = kafka_common_KafkaFuture_get(kafka_Map_get(futures, &brokers[i]), NULL, &error);
        if (error != NULL) {
            admin_fail(error, "Failed to describe log dirs of broker %d", brokers[i]);
            kafka_common_Error_destroy(error);
            continue;
        }
        describe(brokers[i], descriptions);
    }
    kafka_Map_destroy(futures);
    kafka_admin_DescribeLogDirsResult_destroy(result);
    free(brokers);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
