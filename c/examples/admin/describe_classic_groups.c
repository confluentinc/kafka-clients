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
 * Describes classic groups with
 * `kafka_admin_Admin_describe_classic_groups_with_options`: the group's state,
 * protocol type, protocol and coordinator, and per member its ids, host and
 * assigned partitions. With `--authorized-operations` the broker also returns
 * the operations the caller may perform on each group.
 *
 *     admin_describe_classic_groups --authorized-operations legacy-app
 */

#include <stdio.h>
#include <stdlib.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_classic_groups [-X key=value]... [--authorized-operations] <group>...";

/* The member's assigned partitions as `[t-0,t-1]`, freed with free(). */
static char *partitions(const kafka_admin_MemberAssignment_t *assignment) {
    /* Ordered by topic, then partition. */
    kafka_List_t *list = kafka_admin_MemberAssignment_topic_partitions(assignment);
    char *text = admin_format("[");
    for (int32_t i = 0; i < kafka_List_size(list); i++) {
        char *name = kafka_common_TopicPartition_to_string(kafka_List_get(list, i));
        char *next = admin_format("%s%s%s", text, i > 0 ? "," : "", name);
        kafka_string_destroy(name);
        free(text);
        text = next;
    }
    char *done = admin_format("%s]", text);
    free(text);
    kafka_List_destroy(list);
    return done;
}

/* Prints the members of a group description, then frees the list. */
static void print_members(kafka_List_t *members) {
    for (int32_t i = 0; i < kafka_List_size(members); i++) {
        const kafka_admin_MemberDescription_t *member = kafka_List_get(members, i);
        const char *instance_id = kafka_admin_MemberDescription_group_instance_id(member);
        char *client_id = admin_debug_string(kafka_admin_MemberDescription_client_id(member));
        char *assignment = partitions(kafka_admin_MemberDescription_assignment(member));
        printf("  member %s: group instance id %s, client id %s, host %s, assignment %s\n",
               kafka_admin_MemberDescription_consumer_id(member), instance_id != NULL ? instance_id : "none",
               client_id, kafka_admin_MemberDescription_host(member), assignment);
        free(client_id);
        free(assignment);
    }
    kafka_List_destroy(members);
}

/* Prints the authorized operations, when the broker returned them, then frees
 * the list. */
static void print_operations(kafka_List_t *operations) {
    if (operations == NULL) {
        return;
    }
    printf("  authorized operations: ");
    for (int32_t i = 0; i < kafka_List_size(operations); i++) {
        printf("%s%s", i > 0 ? ", " : "", admin_owned(kafka_common_acl_AclOperation_to_string(kafka_List_get(operations, i))));
    }
    printf("\n");
    kafka_List_destroy(operations);
}

static void print_description(const kafka_admin_ClassicGroupDescription_t *description) {
    const kafka_common_Node_t *coordinator = kafka_admin_ClassicGroupDescription_coordinator(description);
    /* `protocol` is the protocol type (`consumer` for consumer groups),
     * `protocol_data` the chosen protocol (the assignor). */
    char *protocol = admin_debug_string(kafka_admin_ClassicGroupDescription_protocol(description));
    char *protocol_data = admin_debug_string(kafka_admin_ClassicGroupDescription_protocol_data(description));
    char *coordinator_id = coordinator != NULL ? admin_format("%d", kafka_common_Node_id(coordinator)) : admin_format("none");
    printf("Group %s: state %s, protocol %s, protocol data %s, coordinator %s, simple %s\n",
           kafka_admin_ClassicGroupDescription_group_id(description),
           admin_owned(kafka_common_ClassicGroupState_to_string(kafka_admin_ClassicGroupDescription_state(description))),
           protocol, protocol_data, coordinator_id,
           kafka_admin_ClassicGroupDescription_is_simple_consumer_group(description) ? "true" : "false");
    free(protocol);
    free(protocol_data);
    free(coordinator_id);
    print_members(kafka_admin_ClassicGroupDescription_members(description));
    print_operations(kafka_admin_ClassicGroupDescription_authorized_operations(description));
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool include_authorized_operations;
    char **groups;
    size_t count;
    if (admin_args_flag(args, "authorized-operations", &include_authorized_operations) != 0 ||
        admin_args_positional(args, &groups, &count) != 0) {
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
    kafka_admin_DescribeClassicGroupsOptions_t *options = kafka_admin_DescribeClassicGroupsOptions_new();
    kafka_admin_DescribeClassicGroupsOptions_set_include_authorized_operations(options, include_authorized_operations);
    kafka_admin_DescribeClassicGroupsResult_t *result =
        kafka_admin_Admin_describe_classic_groups_with_options(admin, group_ids, options);
    kafka_admin_DescribeClassicGroupsOptions_destroy(options);
    kafka_List_destroy(group_ids);
    kafka_Map_t *futures = kafka_admin_DescribeClassicGroupsResult_described_groups(result);
    for (size_t i = 0; i < count; i++) {
        kafka_common_Error_t *error = NULL;
        const kafka_admin_ClassicGroupDescription_t *description =
            kafka_common_KafkaFuture_get(kafka_Map_get(futures, groups[i]), NULL, &error);
        if (error != NULL) {
            admin_fail(error, "Failed to describe group %s", groups[i]);
            kafka_common_Error_destroy(error);
        } else {
            print_description(description);
        }
    }
    kafka_Map_destroy(futures);
    kafka_admin_DescribeClassicGroupsResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
