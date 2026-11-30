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
 * Describes the configuration of resources with
 * `kafka_admin_Admin_describe_configs_with_options`. Each resource is a type
 * (`topic`, `broker`, `broker_logger`, `group` or `client_metrics`) followed by
 * its name; a broker is named by its id. Every entry shows its value, where
 * the value comes from and whether it is the default, sensitive or read-only.
 * With `--synonyms` the broker also returns the other configurations the
 * value could come from, in order of precedence, and with `--documentation`
 * the description of each entry.
 *
 *     admin_describe_configs --synonyms topic orders broker 0
 */

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_describe_configs [-X key=value]... [--synonyms] [--documentation] <type> <name>...\n"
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

static void print_entry(const kafka_admin_ConfigEntry_t *entry) {
    bool sensitive = kafka_admin_ConfigEntry_is_sensitive(entry);
    /* A sensitive entry's value is never returned. */
    const char *value = kafka_admin_ConfigEntry_value(entry);
    if (sensitive) {
        value = "******";
    } else if (value == NULL) {
        value = "null";
    }
    const char *names[3];
    size_t count = 0;
    if (kafka_admin_ConfigEntry_is_default(entry)) {
        names[count++] = "default";
    }
    if (sensitive) {
        names[count++] = "sensitive";
    }
    if (kafka_admin_ConfigEntry_is_read_only(entry)) {
        names[count++] = "read-only";
    }
    printf("  %s = %s [%s]", kafka_admin_ConfigEntry_name(entry), value,
           admin_owned(kafka_admin_ConfigEntry_ConfigSource_to_string(kafka_admin_ConfigEntry_source(entry))));
    for (size_t i = 0; i < count; i++) {
        printf("%s%s", i == 0 ? " (" : ", ", names[i]);
    }
    printf("%s\n", count > 0 ? ")" : "");

    kafka_List_t *synonyms = kafka_admin_ConfigEntry_synonyms(entry);
    for (int32_t i = 0; i < kafka_List_size(synonyms); i++) {
        const kafka_admin_ConfigEntry_ConfigSynonym_t *synonym = kafka_List_get(synonyms, i);
        const char *synonym_value = kafka_admin_ConfigEntry_ConfigSynonym_value(synonym);
        if (sensitive) {
            synonym_value = "******";
        } else if (synonym_value == NULL) {
            synonym_value = "null";
        }
        printf("    synonym %s = %s [%s]\n", kafka_admin_ConfigEntry_ConfigSynonym_name(synonym), synonym_value,
               admin_owned(
                   kafka_admin_ConfigEntry_ConfigSource_to_string(kafka_admin_ConfigEntry_ConfigSynonym_source(synonym))));
    }
    kafka_List_destroy(synonyms);
    /* Some brokers send an empty description even when none was asked for. */
    const char *documentation = kafka_admin_ConfigEntry_documentation(entry);
    if (documentation != NULL && documentation[0] != '\0') {
        printf("    documentation: %s\n", documentation);
    }
}

static int by_name(const void *left, const void *right) {
    return strcmp(kafka_admin_ConfigEntry_name(*(const kafka_admin_ConfigEntry_t *const *)left),
                  kafka_admin_ConfigEntry_name(*(const kafka_admin_ConfigEntry_t *const *)right));
}

static void destroy_resources(kafka_List_t *resources) {
    for (int32_t i = 0; i < kafka_List_size(resources); i++) {
        kafka_common_config_ConfigResource_destroy(kafka_List_get(resources, i));
    }
    kafka_List_destroy(resources);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool include_synonyms;
    bool include_documentation;
    char **positional;
    size_t count;
    if (admin_args_flag(args, "synonyms", &include_synonyms) != 0 ||
        admin_args_flag(args, "documentation", &include_documentation) != 0 ||
        admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 2, true) != 0) {
        return ADMIN_STOP;
    }
    kafka_List_t *resources = kafka_List_new();
    for (size_t i = 0; i < count; i += 2) {
        const kafka_common_config_ConfigResource_Type_t *type;
        if (resource_type(positional[i], &type) != 0) {
            destroy_resources(resources);
            return ADMIN_STOP;
        }
        bool seen = false;
        for (int32_t j = 0; j < kafka_List_size(resources) && !seen; j++) {
            const kafka_common_config_ConfigResource_t *other = kafka_List_get(resources, j);
            seen = kafka_common_config_ConfigResource_type(other) == type &&
                   strcmp(kafka_common_config_ConfigResource_name(other), positional[i + 1]) == 0;
        }
        if (!seen) {
            kafka_List_add(resources, kafka_common_config_ConfigResource_new(type, positional[i + 1]));
        }
    }

    kafka_admin_DescribeConfigsOptions_t *options = kafka_admin_DescribeConfigsOptions_new();
    kafka_admin_DescribeConfigsOptions_set_include_synonyms(options, include_synonyms);
    kafka_admin_DescribeConfigsOptions_set_include_documentation(options, include_documentation);
    kafka_admin_DescribeConfigsResult_t *result = kafka_admin_Admin_describe_configs_with_options(admin, resources, options);
    kafka_admin_DescribeConfigsOptions_destroy(options);
    kafka_Map_t *values = kafka_admin_DescribeConfigsResult_values(result);
    for (int32_t i = 0; i < kafka_List_size(resources); i++) {
        const kafka_common_config_ConfigResource_t *resource = kafka_List_get(resources, i);
        kafka_common_Error_t *error = NULL;
        const kafka_admin_Config_t *config = kafka_common_KafkaFuture_get(kafka_Map_get(values, (void *)resource), NULL, &error);
        if (error != NULL) {
            admin_fail(error, "Failed to describe configs of %s", label(resource));
            kafka_common_Error_destroy(error);
            continue;
        }
        printf("Configs of %s:\n", label(resource));
        kafka_List_t *entries = kafka_admin_Config_entries(config);
        int32_t entry_count = kafka_List_size(entries);
        const kafka_admin_ConfigEntry_t **sorted = calloc((size_t)entry_count + 1, sizeof *sorted);
        for (int32_t j = 0; j < entry_count; j++) {
            sorted[j] = kafka_List_get(entries, j);
        }
        qsort(sorted, (size_t)entry_count, sizeof *sorted, by_name);
        for (int32_t j = 0; j < entry_count; j++) {
            print_entry(sorted[j]);
        }
        free(sorted);
        kafka_List_destroy(entries);
    }
    kafka_Map_destroy(values);
    kafka_admin_DescribeConfigsResult_destroy(result);
    destroy_resources(resources);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
