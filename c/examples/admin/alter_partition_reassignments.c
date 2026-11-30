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
 * Starts or cancels partition reassignments with
 * `kafka_admin_Admin_alter_partition_reassignments`. Each partition is given as
 * topic and partition followed by its new replicas, a comma-separated list of
 * broker ids whose first entry becomes the preferred leader, or by `cancel` to
 * stop an ongoing reassignment. The controller moves the replicas in the
 * background; `admin_list_partition_reassignments` shows the ones still in
 * progress.
 *
 *     admin_alter_partition_reassignments orders 0 1,2,3 orders 1 cancel
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_alter_partition_reassignments [-X key=value]... <topic> <partition> <broker_id,...|cancel>...";

/* The target replicas as `[1,2,3]`, freed with free(). */
static char *ids(const kafka_admin_NewPartitionReassignment_t *reassignment) {
    kafka_List_t *replicas = kafka_admin_NewPartitionReassignment_target_replicas(reassignment);
    char *text = admin_format("[");
    for (int32_t i = 0; i < kafka_List_size(replicas); i++) {
        char *next = admin_format("%s%s%d", text, i > 0 ? "," : "", *(const int32_t *)kafka_List_get(replicas, i));
        free(text);
        text = next;
    }
    char *done = admin_format("%s]", text);
    free(text);
    kafka_List_destroy(replicas);
    return done;
}

/* Parses `<broker_id,...|cancel>` into a reassignment, NULL for `cancel`. */
static int new_reassignment(const kafka_common_TopicPartition_t *partition, const char *spec,
                            kafka_admin_NewPartitionReassignment_t **out) {
    *out = NULL;
    /* No target replicas cancels the partition's reassignment. */
    if (strcmp(spec, "cancel") == 0) {
        return 0;
    }
    admin_strings_t items = admin_comma_list(spec);
    int32_t *broker_ids = calloc(items.count + 1, sizeof *broker_ids);
    int status = 0;
    for (size_t i = 0; i < items.count && status == 0; i++) {
        status = admin_parse_i32("broker id", items.items[i], &broker_ids[i]);
    }
    if (status == 0 && items.count == 0) {
        status = admin_usage("no replicas given for partition %s",
                             admin_owned(kafka_common_TopicPartition_to_string(partition)));
    }
    if (status == 0) {
        /* The list borrows the ids; the reassignment copies them. */
        kafka_List_t *replicas = kafka_List_new();
        for (size_t i = 0; i < items.count; i++) {
            kafka_List_add(replicas, &broker_ids[i]);
        }
        kafka_common_Error_t *error = NULL;
        *out = kafka_admin_NewPartitionReassignment_new(replicas, &error);
        kafka_List_destroy(replicas);
        if (error != NULL) {
            status = admin_error(error);
        }
    }
    free(broker_ids);
    admin_strings_free(&items);
    return status;
}

static void destroy_all(kafka_List_t *partitions, kafka_admin_NewPartitionReassignment_t **reassignments) {
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        kafka_common_TopicPartition_destroy(kafka_List_get(partitions, i));
        kafka_admin_NewPartitionReassignment_destroy(reassignments[i]);
    }
    kafka_List_destroy(partitions);
    free(reassignments);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 3, true) != 0) {
        return ADMIN_STOP;
    }
    /* The partitions in command-line order, each once, and the reassignment of
     * each: a partition given again takes the last reassignment given for it. */
    kafka_List_t *partitions = kafka_List_new();
    kafka_admin_NewPartitionReassignment_t **reassignments = calloc(count / 3, sizeof *reassignments);
    for (size_t i = 0; i < count; i += 3) {
        kafka_common_TopicPartition_t *partition;
        kafka_admin_NewPartitionReassignment_t *reassignment;
        if (admin_topic_partition(&positional[i], &partition) != 0) {
            destroy_all(partitions, reassignments);
            return ADMIN_STOP;
        }
        if (new_reassignment(partition, positional[i + 2], &reassignment) != 0) {
            kafka_common_TopicPartition_destroy(partition);
            destroy_all(partitions, reassignments);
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
            kafka_admin_NewPartitionReassignment_destroy(reassignments[index]);
        } else {
            index = kafka_List_size(partitions);
            kafka_List_add(partitions, partition);
        }
        reassignments[index] = reassignment;
    }

    /* The map borrows the partitions and the reassignments; NULL cancels. */
    kafka_Map_t *request = kafka_Map_new();
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        kafka_Map_put(request, kafka_List_get(partitions, i), reassignments[i]);
    }
    kafka_admin_AlterPartitionReassignmentsResult_t *result =
        kafka_admin_Admin_alter_partition_reassignments(admin, request);
    kafka_Map_destroy(request);
    kafka_Map_t *values = kafka_admin_AlterPartitionReassignmentsResult_values(result);
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        const kafka_common_TopicPartition_t *partition = kafka_List_get(partitions, i);
        const char *name = admin_owned(kafka_common_TopicPartition_to_string(partition));
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_get(kafka_Map_get(values, (void *)partition), NULL, &error);
        if (reassignments[i] != NULL) {
            char *targets = ids(reassignments[i]);
            if (error == NULL) {
                printf("Reassignment of partition %s to %s started\n", name, targets);
            } else {
                admin_fail(error, "Failed to reassign partition %s to %s", name, targets);
            }
            free(targets);
        } else if (error == NULL) {
            printf("Reassignment of partition %s cancelled\n", name);
        } else {
            admin_fail(error, "Failed to cancel the reassignment of partition %s", name);
        }
        kafka_common_Error_destroy(error);
    }
    kafka_Map_destroy(values);
    kafka_admin_AlterPartitionReassignmentsResult_destroy(result);
    destroy_all(partitions, reassignments);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
