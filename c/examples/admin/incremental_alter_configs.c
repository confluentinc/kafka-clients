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
 * Changes the configuration of resources with
 * `kafka_admin_Admin_incremental_alter_configs`. Each resource is a type
 * (`topic`, `broker`, `broker_logger`, `group` or `client_metrics`), a name and
 * a `;`-separated list of operations: `key=SET:value` sets a value,
 * `key=APPEND:value` and `key=SUBTRACT:value` add items to or remove items
 * from a list value, and `key=DELETE` reverts the key to its default. Keys not
 * named keep their current value.
 *
 *     admin_incremental_alter_configs topic orders 'retention.ms=SET:86400000;cleanup.policy=APPEND:compact'
 */

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_incremental_alter_configs [-X key=value]... <type> <name> <key=OP:value;key=DELETE;...>...\n"
    "types: topic, broker, broker_logger, group, client_metrics; OP: SET, APPEND, SUBTRACT";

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

/* `<type in lowercase> <name>`. */
static const char *label(const kafka_common_config_ConfigResource_t *resource) {
    char *type = kafka_common_config_ConfigResource_Type_to_string(kafka_common_config_ConfigResource_type(resource));
    for (char *at = type; *at != '\0'; at++) {
        *at = (char)tolower((unsigned char)*at);
    }
    const char *text = admin_kept(admin_format("%s %s", type, kafka_common_config_ConfigResource_name(resource)));
    kafka_string_destroy(type);
    return text;
}

static int invalid_operation(const char *spec) {
    char *text = admin_debug_string(spec);
    admin_usage("invalid operation %s: expected key=OP:value or key=DELETE", text);
    free(text);
    return ADMIN_STOP;
}

static void destroy_operations(kafka_List_t *operations) {
    for (int32_t i = 0; i < kafka_List_size(operations); i++) {
        kafka_admin_AlterConfigOp_destroy(kafka_List_get(operations, i));
    }
    kafka_List_destroy(operations);
}

/* Parses `key=OP:value;key=DELETE;...`, adding the operations to `operations`. */
static int parse_operations(const char *text, kafka_List_t *operations) {
    int32_t before = kafka_List_size(operations);
    char *copy = admin_format("%s", text);
    int status = 0;
    for (char *spec = copy, *end; status == 0; spec = end + 1) {
        end = strchr(spec, ';');
        if (end != NULL) {
            *end = '\0';
        }
        if (*spec != '\0') {
            char *equals = strchr(spec, '=');
            if (equals == NULL) {
                status = invalid_operation(spec);
                break;
            }
            *equals = '\0';
            const char *key = spec;
            char *operation = equals + 1;
            const kafka_admin_AlterConfigOp_OpType_t *op_type;
            const char *value = NULL;
            if (strcasecmp(operation, "delete") == 0) {
                op_type = kafka_admin_AlterConfigOp_OpType_delete();
            } else {
                char *colon = strchr(operation, ':');
                if (colon == NULL) {
                    *equals = '=';
                    status = invalid_operation(spec);
                    break;
                }
                *colon = '\0';
                static const char *const names[] = {"set", "append", "subtract"};
                size_t index;
                if (admin_choose("operation", operation, names, 3, &index) != 0) {
                    status = ADMIN_STOP;
                    break;
                }
                const kafka_admin_AlterConfigOp_OpType_t *types[] = {kafka_admin_AlterConfigOp_OpType_set(),
                                                                    kafka_admin_AlterConfigOp_OpType_append(),
                                                                    kafka_admin_AlterConfigOp_OpType_subtract()};
                op_type = types[index];
                value = colon + 1;
            }
            kafka_admin_ConfigEntry_t *entry = kafka_admin_ConfigEntry_new(key, value);
            kafka_List_add(operations, kafka_admin_AlterConfigOp_new(entry, op_type));
            kafka_admin_ConfigEntry_destroy(entry);
        }
        if (end == NULL) {
            break;
        }
    }
    free(copy);
    if (status == 0 && kafka_List_size(operations) == before) {
        char *text_quoted = admin_debug_string(text);
        status = admin_usage("no operation in %s", text_quoted);
        free(text_quoted);
    }
    return status;
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 3, true) != 0) {
        return ADMIN_STOP;
    }
    /* One resource per type and name, its operations in command-line order. */
    size_t groups = count / 3;
    kafka_common_config_ConfigResource_t **resources = calloc(groups, sizeof *resources);
    kafka_List_t **operations = calloc(groups, sizeof *operations);
    size_t resource_count = 0;
    int status = 0;
    for (size_t i = 0; i < groups && status == 0; i++) {
        const kafka_common_config_ConfigResource_Type_t *type;
        if (resource_type(positional[3 * i], &type) != 0) {
            status = ADMIN_STOP;
            break;
        }
        const char *name = positional[3 * i + 1];
        size_t at = 0;
        while (at < resource_count && !(kafka_common_config_ConfigResource_type(resources[at]) == type &&
                                        strcmp(kafka_common_config_ConfigResource_name(resources[at]), name) == 0)) {
            at++;
        }
        kafka_List_t *parsed = kafka_List_new();
        if (parse_operations(positional[3 * i + 2], parsed) != 0) {
            destroy_operations(parsed);
            status = ADMIN_STOP;
            break;
        }
        if (at == resource_count) {
            resources[resource_count] = kafka_common_config_ConfigResource_new(type, name);
            operations[resource_count] = kafka_List_new();
            resource_count++;
        }
        for (int32_t j = 0; j < kafka_List_size(parsed); j++) {
            kafka_List_add(operations[at], kafka_List_get(parsed, j));
        }
        kafka_List_destroy(parsed);
    }

    if (status == 0) {
        kafka_Map_t *configs = kafka_Map_new();
        for (size_t i = 0; i < resource_count; i++) {
            kafka_Map_put(configs, resources[i], operations[i]);
        }
        kafka_admin_AlterConfigsResult_t *result = kafka_admin_Admin_incremental_alter_configs(admin, configs);
        kafka_Map_destroy(configs);
        kafka_Map_t *values = kafka_admin_AlterConfigsResult_values(result);
        for (size_t i = 0; i < resource_count; i++) {
            kafka_common_Error_t *error = NULL;
            kafka_common_KafkaFuture_get(kafka_Map_get(values, resources[i]), NULL, &error);
            if (error == NULL) {
                printf("Altered configs of %s\n", label(resources[i]));
            } else {
                admin_fail(error, "Failed to alter configs of %s", label(resources[i]));
                kafka_common_Error_destroy(error);
            }
        }
        kafka_Map_destroy(values);
        kafka_admin_AlterConfigsResult_destroy(result);
    }
    for (size_t i = 0; i < resource_count; i++) {
        kafka_common_config_ConfigResource_destroy(resources[i]);
        destroy_operations(operations[i]);
    }
    free(resources);
    free(operations);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
