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
 * Moves replicas between the log directories of their broker with
 * `kafka_admin_Admin_alter_replica_log_dirs`. Each replica is given as topic,
 * partition and broker id, followed by the absolute path of the target
 * directory, which must be one of the broker's `log.dirs`. The broker copies
 * the replica in the background; `admin_describe_replica_log_dirs` shows the
 * progress.
 *
 * Needs a broker configured with several `log.dirs`.
 *
 *     admin_alter_replica_log_dirs orders 0 1 /var/lib/kafka/data-2
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_alter_replica_log_dirs [-X key=value]... <topic> <partition> <broker_id> <log_dir>...";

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
    if (admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 4, true) != 0) {
        return ADMIN_STOP;
    }
    /* The replicas in command-line order, each once, and the log dir of each:
     * a replica given again moves to the last directory given for it. */
    kafka_List_t *replicas = kafka_List_new();
    const char **log_dirs = calloc(count / 4, sizeof *log_dirs);
    for (size_t i = 0; i < count; i += 4) {
        int32_t partition;
        int32_t broker_id;
        if (admin_parse_i32("partition", positional[i + 1], &partition) != 0 ||
            admin_parse_i32("broker id", positional[i + 2], &broker_id) != 0) {
            destroy_replicas(replicas);
            free(log_dirs);
            return ADMIN_STOP;
        }
        kafka_common_TopicPartitionReplica_t *replica =
            kafka_common_TopicPartitionReplica_new(positional[i], partition, broker_id);
        int32_t index = -1;
        for (int32_t j = 0; j < kafka_List_size(replicas) && index < 0; j++) {
            if (same_replica(kafka_List_get(replicas, j), replica)) {
                index = j;
            }
        }
        if (index >= 0) {
            kafka_common_TopicPartitionReplica_destroy(replica);
        } else {
            index = kafka_List_size(replicas);
            kafka_List_add(replicas, replica);
        }
        log_dirs[index] = positional[i + 3];
    }

    /* The map borrows the replicas and the directories. */
    kafka_Map_t *assignment = kafka_Map_new();
    for (int32_t i = 0; i < kafka_List_size(replicas); i++) {
        kafka_Map_put(assignment, kafka_List_get(replicas, i), (void *)log_dirs[i]);
    }
    kafka_admin_AlterReplicaLogDirsResult_t *result = kafka_admin_Admin_alter_replica_log_dirs(admin, assignment);
    kafka_Map_destroy(assignment);
    kafka_Map_t *values = kafka_admin_AlterReplicaLogDirsResult_values(result);
    for (int32_t i = 0; i < kafka_List_size(replicas); i++) {
        const kafka_common_TopicPartitionReplica_t *replica = kafka_List_get(replicas, i);
        const char *name = admin_owned(kafka_common_TopicPartitionReplica_to_string(replica));
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_get(kafka_Map_get(values, (void *)replica), NULL, &error);
        if (error != NULL) {
            admin_fail(error, "Failed to move replica %s to %s", name, log_dirs[i]);
            kafka_common_Error_destroy(error);
        } else {
            printf("Replica %s moving to %s\n", name, log_dirs[i]);
        }
    }
    kafka_Map_destroy(values);
    kafka_admin_AlterReplicaLogDirsResult_destroy(result);
    destroy_replicas(replicas);
    free(log_dirs);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
