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
 * Adds partitions to existing topics with `kafka_admin_Admin_create_partitions`.
 * Each topic is followed by the total number of partitions it should have,
 * which must be larger than its current count: Kafka never removes
 * partitions. The broker places the new partitions' replicas.
 *
 *     admin_create_partitions orders 6 payments 4
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_create_partitions [-X key=value]... <topic> <total_partitions>...";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 2, true) != 0) {
        return ADMIN_STOP;
    }
    size_t groups = count / 2;
    int32_t *totals = calloc(groups, sizeof *totals);
    /* One request per topic: a later total for the same topic wins. */
    kafka_admin_NewPartitions_t **requests = calloc(groups, sizeof *requests);
    for (size_t i = 0; i < groups; i++) {
        if (admin_parse_i32("partition count", positional[2 * i + 1], &totals[i]) != 0) {
            for (size_t j = 0; j < i; j++) {
                kafka_admin_NewPartitions_destroy(requests[j]);
            }
            free(requests);
            free(totals);
            return ADMIN_STOP;
        }
        for (size_t j = 0; j < i; j++) {
            if (requests[j] != NULL && strcmp(positional[2 * j], positional[2 * i]) == 0) {
                kafka_admin_NewPartitions_destroy(requests[j]);
                requests[j] = NULL;
            }
        }
        requests[i] = kafka_admin_NewPartitions_increase_to(totals[i]);
    }
    kafka_Map_t *new_partitions = kafka_Map_new();
    for (size_t i = 0; i < groups; i++) {
        if (requests[i] != NULL) {
            kafka_Map_put(new_partitions, positional[2 * i], requests[i]);
        }
    }

    kafka_admin_CreatePartitionsResult_t *result = kafka_admin_Admin_create_partitions(admin, new_partitions);
    kafka_Map_destroy(new_partitions);
    kafka_Map_t *values = kafka_admin_CreatePartitionsResult_values(result);
    for (size_t i = 0; i < groups; i++) {
        const char *topic = positional[2 * i];
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_get(kafka_Map_get(values, (void *)topic), NULL, &error);
        if (error == NULL) {
            printf("Topic %s now has %d partitions\n", topic, totals[i]);
        } else {
            admin_fail(error, "Failed to add partitions to topic %s", topic);
            kafka_common_Error_destroy(error);
        }
    }
    kafka_Map_destroy(values);
    kafka_admin_CreatePartitionsResult_destroy(result);
    for (size_t i = 0; i < groups; i++) {
        kafka_admin_NewPartitions_destroy(requests[i]);
    }
    free(requests);
    free(totals);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
