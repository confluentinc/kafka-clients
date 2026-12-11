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
 * Deletes consumer groups, with their committed offsets, with
 * `kafka_admin_Admin_delete_consumer_groups`. Only a group without active
 * members can be deleted.
 *
 *     admin_delete_consumer_groups orders-app payments-app
 */

#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_delete_consumer_groups [-X key=value]... <group>...";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **groups;
    size_t count;
    if (admin_args_positional(args, &groups, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no group given");
    }

    /* The list borrows the group ids; the call copies them. */
    kafka_List_t *group_ids = kafka_List_new();
    for (size_t i = 0; i < count; i++) {
        kafka_List_add(group_ids, groups[i]);
    }
    kafka_admin_DeleteConsumerGroupsResult_t *result = kafka_admin_Admin_delete_consumer_groups(admin, group_ids);
    kafka_List_destroy(group_ids);
    kafka_Map_t *futures = kafka_admin_DeleteConsumerGroupsResult_deleted_groups(result);
    for (size_t i = 0; i < count; i++) {
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_get(kafka_Map_get(futures, groups[i]), NULL, &error);
        if (error != NULL) {
            admin_fail(error, "Failed to delete group %s", groups[i]);
            kafka_common_Error_destroy(error);
        } else {
            printf("Group %s deleted\n", groups[i]);
        }
    }
    kafka_Map_destroy(futures);
    kafka_admin_DeleteConsumerGroupsResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
