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
 * Elects partition leaders with `kafka_admin_Admin_elect_leaders`. A preferred
 * election moves leadership back to the first replica of each partition; an
 * unclean election picks a leader among out-of-sync replicas when no in-sync
 * replica is alive, which may lose records. Without partitions it runs on every
 * partition of the cluster.
 *
 * A partition whose preferred replica already leads fails with
 * `ElectionNotNeededError`, which only means there was nothing to do; when no
 * partition is given, the broker leaves such partitions out of the result.
 *
 *     admin_elect_leaders preferred orders 0 orders 1
 */

#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_elect_leaders [-X key=value]... <preferred|unclean> [<topic> <partition>]...";

static const char *const ELECTION_TYPES[] = {"preferred", "unclean"};

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no election type given");
    }
    size_t choice;
    kafka_List_t *partitions;
    if (admin_choose("election type", positional[0], ELECTION_TYPES, 2, &choice) != 0 ||
        admin_topic_partitions(positional + 1, count - 1, false, &partitions) != 0) {
        return ADMIN_STOP;
    }
    const kafka_common_ElectionType_t *election_type =
        choice == 0 ? kafka_common_ElectionType_preferred() : kafka_common_ElectionType_unclean();

    /* No partitions (NULL) elects leaders for every partition. */
    kafka_admin_ElectLeadersResult_t *result =
        kafka_admin_Admin_elect_leaders(admin, election_type, kafka_List_size(partitions) == 0 ? NULL : partitions);
    admin_topic_partitions_destroy(partitions);
    kafka_common_KafkaFuture_t *future = kafka_admin_ElectLeadersResult_partitions(result);
    kafka_common_Error_t *error = NULL;
    /* Ordered by topic, then partition; each value an error or NULL. */
    const kafka_Map_t *outcomes = kafka_common_KafkaFuture_get(future, NULL, &error);
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else if (kafka_Map_size(outcomes) == 0) {
        /* Asked for every partition, the broker leaves out those already led by
         * their preferred replica. */
        printf("No leader election needed\n");
    } else {
        for (int32_t i = 0; i < kafka_Map_size(outcomes); i++) {
            const char *name = admin_owned(kafka_common_TopicPartition_to_string(kafka_Map_key(outcomes, i)));
            const kafka_common_Error_t *outcome = kafka_Map_value(outcomes, i);
            if (outcome == NULL) {
                printf("Leader elected for %s\n", name);
            } else {
                admin_fail(outcome, "Failed to elect leader for %s", name);
            }
        }
    }
    kafka_common_KafkaFuture_destroy(future);
    kafka_admin_ElectLeadersResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
