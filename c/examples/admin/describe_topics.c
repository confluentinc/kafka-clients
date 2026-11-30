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
 * Describes topics with `kafka_admin_Admin_describe_topics_with_topic_names_options`:
 * the topic id and, per partition, the leader, the replicas and the in-sync
 * replicas. With `--authorized-operations` the broker also returns the
 * operations the caller may perform on each topic.
 *
 *     admin_describe_topics --authorized-operations orders
 */

#include <stdio.h>
#include <stdlib.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_topics [-X key=value]... [--authorized-operations] <topic>...";

/* `[<id>,<id>,...]` of a list of nodes, which this frees; the text is freed
 * with free(). */
static char *ids(kafka_List_t *nodes) {
    char *text = admin_format("%s", "[");
    for (int32_t i = 0; i < kafka_List_size(nodes); i++) {
        char *longer = admin_format("%s%s%d", text, i > 0 ? "," : "", kafka_common_Node_id(kafka_List_get(nodes, i)));
        free(text);
        text = longer;
    }
    char *closed = admin_format("%s]", text);
    free(text);
    kafka_List_destroy(nodes);
    return closed;
}

static void describe(const kafka_admin_TopicDescription_t *description) {
    kafka_common_Uuid_t *topic_id = kafka_admin_TopicDescription_topic_id(description);
    printf("Topic %s (id %s)%s\n", kafka_admin_TopicDescription_name(description),
           admin_owned(kafka_common_Uuid_to_string(topic_id)),
           kafka_admin_TopicDescription_is_internal(description) ? " internal" : "");
    kafka_common_Uuid_destroy(topic_id);
    kafka_List_t *partitions = kafka_admin_TopicDescription_partitions(description);
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        const kafka_common_TopicPartitionInfo_t *partition = kafka_List_get(partitions, i);
        const kafka_common_Node_t *leader = kafka_common_TopicPartitionInfo_leader(partition);
        char leader_text[16] = "none";
        if (leader != NULL) {
            snprintf(leader_text, sizeof leader_text, "%d", kafka_common_Node_id(leader));
        }
        char *replicas = ids(kafka_common_TopicPartitionInfo_replicas(partition));
        char *isr = ids(kafka_common_TopicPartitionInfo_isr(partition));
        printf("  partition %d: leader %s, replicas %s, isr %s\n", kafka_common_TopicPartitionInfo_partition(partition),
               leader_text, replicas, isr);
        free(replicas);
        free(isr);
    }
    kafka_List_destroy(partitions);
    kafka_List_t *operations = kafka_admin_TopicDescription_authorized_operations(description);
    if (operations != NULL) {
        printf("  authorized operations: ");
        for (int32_t i = 0; i < kafka_List_size(operations); i++) {
            printf("%s%s", i > 0 ? ", " : "",
                   admin_owned(kafka_common_acl_AclOperation_to_string(kafka_List_get(operations, i))));
        }
        printf("\n");
        kafka_List_destroy(operations);
    }
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool include_authorized_operations;
    char **topics;
    size_t count;
    if (admin_args_flag(args, "authorized-operations", &include_authorized_operations) != 0 ||
        admin_args_positional(args, &topics, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no topic given");
    }

    kafka_List_t *names = kafka_List_new();
    for (size_t i = 0; i < count; i++) {
        kafka_List_add(names, topics[i]);
    }
    kafka_admin_DescribeTopicsOptions_t *options = kafka_admin_DescribeTopicsOptions_new();
    kafka_admin_DescribeTopicsOptions_set_include_authorized_operations(options, include_authorized_operations);
    kafka_admin_DescribeTopicsResult_t *result =
        kafka_admin_Admin_describe_topics_with_topic_names_options(admin, names, options);
    kafka_admin_DescribeTopicsOptions_destroy(options);
    kafka_List_destroy(names);
    /* A by-name call keys its futures by topic name. */
    kafka_Map_t *futures = kafka_admin_DescribeTopicsResult_topic_name_values(result);
    if (futures != NULL) {
        for (size_t i = 0; i < count; i++) {
            kafka_common_Error_t *error = NULL;
            const kafka_admin_TopicDescription_t *description =
                kafka_common_KafkaFuture_get(kafka_Map_get(futures, topics[i]), NULL, &error);
            if (error == NULL) {
                describe(description);
            } else {
                admin_fail(error, "Failed to describe topic %s", topics[i]);
                kafka_common_Error_destroy(error);
            }
        }
        kafka_Map_destroy(futures);
    }
    kafka_admin_DescribeTopicsResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
