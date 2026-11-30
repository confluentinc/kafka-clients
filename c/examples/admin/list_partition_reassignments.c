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
 * Lists the ongoing partition reassignments with
 * `kafka_admin_Admin_list_partition_reassignments`: per partition its current
 * replicas and the replicas being added and removed. Without partitions it
 * lists every reassignment in the cluster.
 *
 *     admin_list_partition_reassignments orders 0 orders 1
 */

#include <stdio.h>
#include <stdlib.h>

#include "common.h"

static const char USAGE[] = "usage: admin_list_partition_reassignments [-X key=value]... [<topic> <partition>]...";

/* An owned list of `int32_t *` broker ids as `[1,2,3]`; frees the list. The
 * text is freed with free(). */
static char *ids(kafka_List_t *replicas) {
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

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    kafka_List_t *partitions;
    if (admin_args_positional(args, &positional, &count) != 0 ||
        admin_topic_partitions(positional, count, false, &partitions) != 0) {
        return ADMIN_STOP;
    }

    kafka_admin_ListPartitionReassignmentsResult_t *result =
        kafka_List_size(partitions) == 0
            ? kafka_admin_Admin_list_partition_reassignments(admin)
            : kafka_admin_Admin_list_partition_reassignments_with_partitions(admin, partitions);
    admin_topic_partitions_destroy(partitions);
    kafka_common_KafkaFuture_t *future = kafka_admin_ListPartitionReassignmentsResult_reassignments(result);
    kafka_common_Error_t *error = NULL;
    /* Ordered by topic, then partition. */
    const kafka_Map_t *reassignments = kafka_common_KafkaFuture_get(future, NULL, &error);
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else if (kafka_Map_size(reassignments) == 0) {
        printf("No ongoing reassignments\n");
    } else {
        for (int32_t i = 0; i < kafka_Map_size(reassignments); i++) {
            const kafka_common_TopicPartition_t *partition = kafka_Map_key(reassignments, i);
            const kafka_admin_PartitionReassignment_t *reassignment = kafka_Map_value(reassignments, i);
            char *replicas = ids(kafka_admin_PartitionReassignment_replicas(reassignment));
            char *adding = ids(kafka_admin_PartitionReassignment_adding_replicas(reassignment));
            char *removing = ids(kafka_admin_PartitionReassignment_removing_replicas(reassignment));
            printf("Partition %s: replicas %s, adding %s, removing %s\n",
                   admin_owned(kafka_common_TopicPartition_to_string(partition)), replicas, adding, removing);
            free(replicas);
            free(adding);
            free(removing);
        }
    }
    kafka_common_KafkaFuture_destroy(future);
    kafka_admin_ListPartitionReassignmentsResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
