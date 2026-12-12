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
 * Describes where replicas live with `kafka_admin_Admin_describe_replica_log_dirs`:
 * for each replica, given as topic, partition and broker id, the log directory
 * that holds it and, while the broker moves it, the directory it moves to.
 *
 *     admin_describe_replica_log_dirs orders 0 1 orders 1 2
 */

#include <inttypes.h>
#include <stdio.h>
#include <string.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_describe_replica_log_dirs [-X key=value]... <topic> <partition> <broker_id>...";

static bool same_replica(const kafka_common_TopicPartitionReplica_t *a, const kafka_common_TopicPartitionReplica_t *b) {
    return strcmp(kafka_common_TopicPartitionReplica_topic(a), kafka_common_TopicPartitionReplica_topic(b)) == 0 &&
           kafka_common_TopicPartitionReplica_partition(a) == kafka_common_TopicPartitionReplica_partition(b) &&
           kafka_common_TopicPartitionReplica_broker_id(a) == kafka_common_TopicPartitionReplica_broker_id(b);
}

static void destroy_replicas(kafka_List_t *replicas) {
    for (int32_t i = 0; i < kafka_List_size(replicas); i++) {
        kafka_common_TopicPartitionReplica_destroy(kafka_List_get(replicas, i));
    }
    kafka_List_destroy(replicas);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 3, true) != 0) {
        return ADMIN_STOP;
    }
    kafka_List_t *replicas = kafka_List_new();
    for (size_t i = 0; i < count; i += 3) {
        int32_t partition;
        int32_t broker_id;
        if (admin_parse_i32("partition", positional[i + 1], &partition) != 0 ||
            admin_parse_i32("broker id", positional[i + 2], &broker_id) != 0) {
            destroy_replicas(replicas);
            return ADMIN_STOP;
        }
        kafka_common_TopicPartitionReplica_t *replica =
            kafka_common_TopicPartitionReplica_new(positional[i], partition, broker_id);
        bool seen = false;
        for (int32_t j = 0; j < kafka_List_size(replicas) && !seen; j++) {
            seen = same_replica(kafka_List_get(replicas, j), replica);
        }
        if (seen) {
            kafka_common_TopicPartitionReplica_destroy(replica);
        } else {
            kafka_List_add(replicas, replica);
        }
    }

    kafka_admin_DescribeReplicaLogDirsResult_t *result = kafka_admin_Admin_describe_replica_log_dirs(admin, replicas);
    kafka_Map_t *values = kafka_admin_DescribeReplicaLogDirsResult_values(result);
    for (int32_t i = 0; i < kafka_List_size(replicas); i++) {
        const kafka_common_TopicPartitionReplica_t *replica = kafka_List_get(replicas, i);
        const char *name = admin_owned(kafka_common_TopicPartitionReplica_to_string(replica));
        kafka_common_Error_t *error = NULL;
        const kafka_admin_DescribeReplicaLogDirsResult_ReplicaLogDirInfo_t *info =
            kafka_common_KafkaFuture_get(kafka_Map_get(values, (void *)replica), NULL, &error);
        if (error != NULL) {
            admin_fail(error, "Failed to describe replica %s", name);
            kafka_common_Error_destroy(error);
            continue;
        }
        const char *current = kafka_admin_DescribeReplicaLogDirsResult_ReplicaLogDirInfo_current_replica_log_dir(info);
        printf("Replica %s: log dir %s, offset lag %" PRId64, name, current != NULL ? current : "none",
               kafka_admin_DescribeReplicaLogDirsResult_ReplicaLogDirInfo_current_replica_offset_lag(info));
        const char *future_dir = kafka_admin_DescribeReplicaLogDirsResult_ReplicaLogDirInfo_future_replica_log_dir(info);
        if (future_dir != NULL) {
            printf(", moving to %s, future offset lag %" PRId64, future_dir,
                   kafka_admin_DescribeReplicaLogDirsResult_ReplicaLogDirInfo_future_replica_offset_lag(info));
        }
        printf("\n");
    }
    kafka_Map_destroy(values);
    kafka_admin_DescribeReplicaLogDirsResult_destroy(result);
    destroy_replicas(replicas);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
