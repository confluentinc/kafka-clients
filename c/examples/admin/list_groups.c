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
 * Lists the groups known to the cluster with
 * `kafka_admin_Admin_list_groups_with_options`. `--states` keeps only the groups
 * in the given states and `--types` only the groups of the given types. The
 * call asks every broker; a broker that fails is reported and the listings of
 * the others are still printed.
 *
 *     admin_list_groups --states=stable,empty --types=consumer,classic
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_list_groups [-X key=value]... [--states=state,...] [--types=type,...]";

static const char *const STATES[] = {"preparing_rebalance", "completing_rebalance", "stable",
                                     "dead",                "empty",                "assigning",
                                     "reconciling",         "not_ready",            "unknown"};

static const kafka_common_GroupState_t *state_of(size_t index) {
    switch (index) {
    case 0:
        return kafka_common_GroupState_preparing_rebalance();
    case 1:
        return kafka_common_GroupState_completing_rebalance();
    case 2:
        return kafka_common_GroupState_stable();
    case 3:
        return kafka_common_GroupState_dead();
    case 4:
        return kafka_common_GroupState_empty();
    case 5:
        return kafka_common_GroupState_assigning();
    case 6:
        return kafka_common_GroupState_reconciling();
    case 7:
        return kafka_common_GroupState_not_ready();
    default:
        return kafka_common_GroupState_unknown();
    }
}

static const char *const TYPES[] = {"consumer", "classic", "share", "streams"};

static const kafka_common_GroupType_t *type_of(size_t index) {
    switch (index) {
    case 0:
        return kafka_common_GroupType_consumer();
    case 1:
        return kafka_common_GroupType_classic();
    case 2:
        return kafka_common_GroupType_share();
    default:
        return kafka_common_GroupType_streams();
    }
}

static int compare_listings(const void *left, const void *right) {
    return strcmp(kafka_admin_GroupListing_group_id(*(const kafka_admin_GroupListing_t *const *)left),
                  kafka_admin_GroupListing_group_id(*(const kafka_admin_GroupListing_t *const *)right));
}

/* Parses a comma-separated `--states` or `--types` value into a list of the
 * singletons `of` returns for the chosen names. */
static int choices(const char *what, const char *text, const char *const *names, size_t count,
                   const void *(*of)(size_t), kafka_List_t *out) {
    admin_strings_t items = admin_comma_list(text != NULL ? text : "");
    int status = 0;
    for (size_t i = 0; i < items.count && status == 0; i++) {
        size_t index;
        status = admin_choose(what, items.items[i], names, count, &index);
        if (status == 0) {
            kafka_List_add(out, (void *)of(index));
        }
    }
    admin_strings_free(&items);
    return status;
}

static const void *any_state(size_t index) {
    return state_of(index);
}

static const void *any_type(size_t index) {
    return type_of(index);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    const char *states_text;
    const char *types_text;
    char **positional;
    size_t count;
    if (admin_args_value(args, "states", &states_text) != 0 || admin_args_value(args, "types", &types_text) != 0 ||
        admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count > 0) {
        return admin_usage("unexpected positional argument");
    }
    /* The lists borrow the singletons; the options copy them. */
    kafka_List_t *states = kafka_List_new();
    kafka_List_t *types = kafka_List_new();
    if (choices("group state", states_text, STATES, sizeof STATES / sizeof *STATES, any_state, states) != 0 ||
        choices("group type", types_text, TYPES, sizeof TYPES / sizeof *TYPES, any_type, types) != 0) {
        kafka_List_destroy(states);
        kafka_List_destroy(types);
        return ADMIN_STOP;
    }

    kafka_admin_ListGroupsOptions_t *options = kafka_admin_ListGroupsOptions_new();
    kafka_admin_ListGroupsOptions_in_group_states(options, states);
    kafka_admin_ListGroupsOptions_with_types(options, types);
    kafka_List_destroy(states);
    kafka_List_destroy(types);
    kafka_admin_ListGroupsResult_t *result = kafka_admin_Admin_list_groups_with_options(admin, options);
    kafka_admin_ListGroupsOptions_destroy(options);

    /* `valid` never fails: a broker's failure is in `errors` instead. */
    kafka_common_KafkaFuture_t *valid = kafka_admin_ListGroupsResult_valid(result);
    kafka_common_KafkaFuture_t *errors_future = kafka_admin_ListGroupsResult_errors(result);
    kafka_common_Error_t *error = NULL;
    const kafka_List_t *listings = kafka_common_KafkaFuture_get(valid, NULL, &error);
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else {
        size_t listing_count = (size_t)kafka_List_size(listings);
        const kafka_admin_GroupListing_t **sorted = calloc(listing_count + 1, sizeof *sorted);
        for (size_t i = 0; i < listing_count; i++) {
            sorted[i] = kafka_List_get(listings, (int32_t)i);
        }
        qsort(sorted, listing_count, sizeof *sorted, compare_listings);
        for (size_t i = 0; i < listing_count; i++) {
            const kafka_common_GroupType_t *type = kafka_admin_GroupListing_type(sorted[i]);
            const kafka_common_GroupState_t *state = kafka_admin_GroupListing_group_state(sorted[i]);
            char *protocol = admin_debug_string(kafka_admin_GroupListing_protocol(sorted[i]));
            printf("Group %s: type %s, state %s, protocol %s, simple %s\n", kafka_admin_GroupListing_group_id(sorted[i]),
                   type != NULL ? admin_owned(kafka_common_GroupType_to_string(type)) : "none",
                   state != NULL ? admin_owned(kafka_common_GroupState_to_string(state)) : "none", protocol,
                   kafka_admin_GroupListing_is_simple_consumer_group(sorted[i]) ? "true" : "false");
            free(protocol);
        }
        free(sorted);
        const kafka_List_t *errors = kafka_common_KafkaFuture_get(errors_future, NULL, &error);
        if (error != NULL) {
            status = admin_error(error);
        } else {
            for (int32_t i = 0; i < kafka_List_size(errors); i++) {
                admin_fail(kafka_List_get(errors, i), "Failed to list groups");
            }
        }
    }
    kafka_common_KafkaFuture_destroy(valid);
    kafka_common_KafkaFuture_destroy(errors_future);
    kafka_admin_ListGroupsResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
