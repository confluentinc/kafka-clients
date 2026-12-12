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
 * Sets a group's committed offsets with
 * `kafka_admin_Admin_alter_consumer_group_offsets`. The group must have no
 * active members: the broker rejects the change while consumers are in the
 * group. A group that does not exist yet is created with the given offsets.
 *
 *     admin_alter_consumer_group_offsets orders-app orders 0 42 orders 1 17
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_alter_consumer_group_offsets [-X key=value]... <group> (<topic> <partition> <offset>)...";

static void destroy_all(kafka_List_t *partitions, kafka_consumer_OffsetAndMetadata_t **offsets) {
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        kafka_common_TopicPartition_destroy(kafka_List_get(partitions, i));
        kafka_consumer_OffsetAndMetadata_destroy(offsets[i]);
    }
    kafka_List_destroy(partitions);
    free(offsets);
}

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
    char **rest = positional + 1;
    size_t rest_count = count - 1;
    if (admin_groups(rest_count, 3, true) != 0) {
        return ADMIN_STOP;
    }

    /* The partitions in command-line order, each once, and the offset of each:
     * a partition given again takes the last offset given for it. */
    kafka_List_t *partitions = kafka_List_new();
    kafka_consumer_OffsetAndMetadata_t **offsets = calloc(rest_count / 3, sizeof *offsets);
    for (size_t i = 0; i < rest_count; i += 3) {
        kafka_common_TopicPartition_t *partition;
        int64_t value;
        if (admin_topic_partition(&rest[i], &partition) != 0) {
            destroy_all(partitions, offsets);
            return ADMIN_STOP;
        }
        kafka_common_Error_t *error = NULL;
        kafka_consumer_OffsetAndMetadata_t *offset = NULL;
        if (admin_parse_i64("offset", rest[i + 2], &value) == 0) {
            offset = kafka_consumer_OffsetAndMetadata_new(value, &error);
            if (error != NULL) {
                admin_error(error);
            }
        }
        if (offset == NULL) {
            kafka_common_TopicPartition_destroy(partition);
            destroy_all(partitions, offsets);
            return ADMIN_STOP;
        }
        int32_t index = -1;
        for (int32_t j = 0; j < kafka_List_size(partitions) && index < 0; j++) {
            if (admin_same_partition(kafka_List_get(partitions, j), partition)) {
                index = j;
            }
        }
        if (index >= 0) {
            kafka_common_TopicPartition_destroy(partition);
            kafka_consumer_OffsetAndMetadata_destroy(offsets[index]);
        } else {
            index = kafka_List_size(partitions);
            kafka_List_add(partitions, partition);
        }
        offsets[index] = offset;
    }

    /* The map borrows the partitions and the offsets. */
    kafka_Map_t *request = kafka_Map_new();
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        kafka_Map_put(request, kafka_List_get(partitions, i), offsets[i]);
    }
    kafka_admin_AlterConsumerGroupOffsetsResult_t *result =
        kafka_admin_Admin_alter_consumer_group_offsets(admin, group, request);
    kafka_Map_destroy(request);
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        const kafka_common_TopicPartition_t *partition = kafka_List_get(partitions, i);
        const char *name = admin_owned(kafka_common_TopicPartition_to_string(partition));
        kafka_common_KafkaFuture_t *future = kafka_admin_AlterConsumerGroupOffsetsResult_partition_result(result, partition);
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_get(future, NULL, &error);
        if (error != NULL) {
            admin_fail(error, "Failed to alter group %s offset for %s", group, name);
            kafka_common_Error_destroy(error);
        } else {
            printf("Group %s: %s offset set to %" PRId64 "\n", group, name,
                   kafka_consumer_OffsetAndMetadata_offset(offsets[i]));
        }
        kafka_common_KafkaFuture_destroy(future);
    }
    kafka_admin_AlterConsumerGroupOffsetsResult_destroy(result);
    destroy_all(partitions, offsets);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
