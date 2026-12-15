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
 * Lists the resources that have a configuration with
 * `kafka_admin_Admin_list_config_resources_with_options`. Without arguments
 * every resource type is listed; otherwise only the given types (`topic`,
 * `broker`, `broker_logger`, `group` or `client_metrics`).
 *
 *     admin_list_config_resources topic group
 */

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_list_config_resources [-X key=value]... [<type>...]\n"
                            "types: topic, broker, broker_logger, group, client_metrics";

static int resource_type(const char *text, const kafka_common_config_ConfigResource_Type_t **out) {
    static const char *const names[] = {"topic", "broker", "broker_logger", "group", "client_metrics"};
    size_t index;
    if (admin_choose("resource type", text, names, 5, &index) != 0) {
        return ADMIN_STOP;
    }
    const kafka_common_config_ConfigResource_Type_t *types[] = {
        kafka_common_config_ConfigResource_Type_topic(),         kafka_common_config_ConfigResource_Type_broker(),
        kafka_common_config_ConfigResource_Type_broker_logger(), kafka_common_config_ConfigResource_Type_group(),
        kafka_common_config_ConfigResource_Type_client_metrics(),
    };
    *out = types[index];
    return 0;
}

/* A resource as printed: its type in lowercase and its name. */
typedef struct {
    char *type;
    const char *name;
} listed_t;

static int by_type_then_name(const void *left, const void *right) {
    const listed_t *a = left;
    const listed_t *b = right;
    int order = strcmp(a->type, b->type);
    return order != 0 ? order : strcmp(a->name, b->name);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    /* A set: each type once. */
    kafka_List_t *types = kafka_List_new();
    for (size_t i = 0; i < count; i++) {
        const kafka_common_config_ConfigResource_Type_t *type;
        if (resource_type(positional[i], &type) != 0) {
            kafka_List_destroy(types);
            return ADMIN_STOP;
        }
        bool seen = false;
        for (int32_t j = 0; j < kafka_List_size(types); j++) {
            seen = seen || kafka_List_get(types, j) == type;
        }
        if (!seen) {
            kafka_List_add(types, (void *)type);
        }
    }
    kafka_admin_ListConfigResourcesResult_t *result;
    if (kafka_List_size(types) == 0) {
        result = kafka_admin_Admin_list_config_resources(admin);
    } else {
        kafka_admin_ListConfigResourcesOptions_t *options = kafka_admin_ListConfigResourcesOptions_new();
        result = kafka_admin_Admin_list_config_resources_with_options(admin, types, options);
        kafka_admin_ListConfigResourcesOptions_destroy(options);
    }
    kafka_List_destroy(types);

    int status = 0;
    kafka_common_KafkaFuture_t *future = kafka_admin_ListConfigResourcesResult_all(result);
    kafka_common_Error_t *error = NULL;
    const kafka_List_t *resources = kafka_common_KafkaFuture_get(future, NULL, &error);
    if (error != NULL) {
        status = admin_error(error);
    } else {
        int32_t resource_count = kafka_List_size(resources);
        listed_t *listed = calloc((size_t)resource_count + 1, sizeof *listed);
        for (int32_t i = 0; i < resource_count; i++) {
            const kafka_common_config_ConfigResource_t *resource = kafka_List_get(resources, i);
            listed[i].type =
                kafka_common_config_ConfigResource_Type_to_string(kafka_common_config_ConfigResource_type(resource));
            for (char *at = listed[i].type; *at != '\0'; at++) {
                *at = (char)tolower((unsigned char)*at);
            }
            listed[i].name = kafka_common_config_ConfigResource_name(resource);
        }
        qsort(listed, (size_t)resource_count, sizeof *listed, by_type_then_name);
        for (int32_t i = 0; i < resource_count; i++) {
            printf("%s %s\n", listed[i].type, listed[i].name);
            kafka_string_destroy(listed[i].type);
        }
        free(listed);
    }
    kafka_common_KafkaFuture_destroy(future);
    kafka_admin_ListConfigResourcesResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
