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
 * Lists the topics in the cluster with `kafka_admin_Admin_list_topics_with_options`:
 * each topic's name and id. Internal topics such as `__consumer_offsets` are
 * left out unless `--internal` is given.
 *
 *     admin_list_topics --internal
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_list_topics [-X key=value]... [--internal]";

static int by_name(const void *left, const void *right) {
    return strcmp(kafka_admin_TopicListing_name(*(const kafka_admin_TopicListing_t *const *)left),
                  kafka_admin_TopicListing_name(*(const kafka_admin_TopicListing_t *const *)right));
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool list_internal;
    char **positional;
    size_t count;
    if (admin_args_flag(args, "internal", &list_internal) != 0 ||
        admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count != 0) {
        return admin_usage("unexpected argument");
    }

    kafka_admin_ListTopicsOptions_t *options = kafka_admin_ListTopicsOptions_new();
    kafka_admin_ListTopicsOptions_set_list_internal(options, list_internal);
    kafka_admin_ListTopicsResult_t *result = kafka_admin_Admin_list_topics_with_options(admin, options);
    kafka_admin_ListTopicsOptions_destroy(options);
    kafka_common_KafkaFuture_t *future = kafka_admin_ListTopicsResult_listings(result);
    kafka_common_Error_t *error = NULL;
    const kafka_List_t *listings = kafka_common_KafkaFuture_get(future, NULL, &error);
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else {
        int32_t listing_count = kafka_List_size(listings);
        const kafka_admin_TopicListing_t **sorted = calloc((size_t)listing_count + 1, sizeof *sorted);
        for (int32_t i = 0; i < listing_count; i++) {
            sorted[i] = kafka_List_get(listings, i);
        }
        qsort(sorted, (size_t)listing_count, sizeof *sorted, by_name);
        for (int32_t i = 0; i < listing_count; i++) {
            kafka_common_Uuid_t *topic_id = kafka_admin_TopicListing_topic_id(sorted[i]);
            printf("Topic %s (id %s)%s\n", kafka_admin_TopicListing_name(sorted[i]),
                   admin_owned(kafka_common_Uuid_to_string(topic_id)),
                   kafka_admin_TopicListing_is_internal(sorted[i]) ? " internal" : "");
            kafka_common_Uuid_destroy(topic_id);
        }
        free(sorted);
    }
    kafka_common_KafkaFuture_destroy(future);
    kafka_admin_ListTopicsResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
