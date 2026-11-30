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
 * Deletes a group's committed offsets for the given partitions with
 * `kafka_admin_Admin_delete_consumer_group_offsets`. The broker refuses to
 * delete the offsets of a topic the group is still subscribed to.
 *
 *     admin_delete_consumer_group_offsets orders-app orders 0 orders 1
 */

#include <stdio.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_delete_consumer_group_offsets [-X key=value]... <group> (<topic> <partition>)...";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no group given");
    }
    const char *group = positional[0];
    kafka_List_t *given;
    if (admin_topic_partitions(positional + 1, count - 1, true, &given) != 0) {
        return ADMIN_STOP;
    }
    /* Each partition once, in command-line order. */
    kafka_List_t *partitions = kafka_List_new();
    for (int32_t i = 0; i < kafka_List_size(given); i++) {
        kafka_common_TopicPartition_t *partition = kafka_List_get(given, i);
        bool seen = false;
        for (int32_t j = 0; j < kafka_List_size(partitions) && !seen; j++) {
            seen = admin_same_partition(kafka_List_get(partitions, j), partition);
        }
        if (!seen) {
            kafka_List_add(partitions, partition);
        }
    }

    kafka_admin_DeleteConsumerGroupOffsetsResult_t *result =
        kafka_admin_Admin_delete_consumer_group_offsets(admin, group, partitions);
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        const kafka_common_TopicPartition_t *partition = kafka_List_get(partitions, i);
        const char *name = admin_owned(kafka_common_TopicPartition_to_string(partition));
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_t *future =
            kafka_admin_DeleteConsumerGroupOffsetsResult_partition_result(result, partition, &error);
        if (error == NULL) {
            kafka_common_KafkaFuture_get(future, NULL, &error);
        }
        if (error != NULL) {
            admin_fail(error, "Failed to delete group %s offset for %s", group, name);
            kafka_common_Error_destroy(error);
        } else {
            printf("Group %s: %s offset deleted\n", group, name);
        }
        kafka_common_KafkaFuture_destroy(future);
    }
    kafka_admin_DeleteConsumerGroupOffsetsResult_destroy(result);
    /* `partitions` borrows the handles `given` owns. */
    kafka_List_destroy(partitions);
    admin_topic_partitions_destroy(given);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
