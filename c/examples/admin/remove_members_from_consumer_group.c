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
 * Removes members from a classic consumer group with
 * `kafka_admin_Admin_remove_members_from_consumer_group_with_options`. Given
 * group instance ids, it removes those static members; given none, it removes
 * every member of the group, failing when the group has none. `--reason` is
 * sent to the broker with the request.
 *
 *     admin_remove_members_from_consumer_group --reason=maintenance orders-app instance-1
 */

#include <stdio.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_remove_members_from_consumer_group [-X key=value]... [--reason=text] <group> [<instance_id>]...";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    const char *reason;
    char **positional;
    size_t count;
    if (admin_args_value(args, "reason", &reason) != 0 || admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no group given");
    }
    const char *group = positional[0];

    kafka_List_t *members = kafka_List_new();
    for (size_t i = 1; i < count; i++) {
        kafka_List_add(members, kafka_admin_MemberToRemove_new(positional[i]));
    }
    kafka_common_Error_t *error = NULL;
    kafka_admin_RemoveMembersFromConsumerGroupOptions_t *options =
        kafka_List_size(members) == 0 ? kafka_admin_RemoveMembersFromConsumerGroupOptions_new()
                                      : kafka_admin_RemoveMembersFromConsumerGroupOptions_with_members(members, &error);
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else {
        kafka_admin_RemoveMembersFromConsumerGroupOptions_set_reason(options, reason);
        kafka_admin_RemoveMembersFromConsumerGroupResult_t *result =
            kafka_admin_Admin_remove_members_from_consumer_group_with_options(admin, group, options);
        if (kafka_List_size(members) == 0) {
            kafka_common_KafkaFuture_t *future = kafka_admin_RemoveMembersFromConsumerGroupResult_all(result);
            kafka_common_KafkaFuture_get(future, NULL, &error);
            if (error != NULL) {
                admin_fail(error, "Failed to remove all members from group %s", group);
                kafka_common_Error_destroy(error);
            } else {
                printf("Group %s: all members removed\n", group);
            }
            kafka_common_KafkaFuture_destroy(future);
        }
        for (int32_t i = 0; i < kafka_List_size(members); i++) {
            const kafka_admin_MemberToRemove_t *member = kafka_List_get(members, i);
            const char *instance_id = kafka_admin_MemberToRemove_group_instance_id(member);
            error = NULL;
            kafka_common_KafkaFuture_t *future =
                kafka_admin_RemoveMembersFromConsumerGroupResult_member_result(result, member, &error);
            if (error == NULL) {
                kafka_common_KafkaFuture_get(future, NULL, &error);
            }
            if (error != NULL) {
                admin_fail(error, "Failed to remove member %s from group %s", instance_id, group);
                kafka_common_Error_destroy(error);
            } else {
                printf("Group %s: member %s removed\n", group, instance_id);
            }
            kafka_common_KafkaFuture_destroy(future);
        }
        kafka_admin_RemoveMembersFromConsumerGroupResult_destroy(result);
    }
    kafka_admin_RemoveMembersFromConsumerGroupOptions_destroy(options);
    for (int32_t i = 0; i < kafka_List_size(members); i++) {
        kafka_admin_MemberToRemove_destroy(kafka_List_get(members, i));
    }
    kafka_List_destroy(members);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
