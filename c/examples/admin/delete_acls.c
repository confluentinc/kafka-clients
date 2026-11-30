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
 * Deletes the ACL bindings that match the given filters with
 * `kafka_admin_Admin_delete_acls`.
 *
 * Each filter is seven arguments: resource type, resource name, pattern type,
 * principal, host, operation and permission type. Enum values are matched by
 * name, ignoring case, and accept `any`; the pattern type also accepts
 * `match`. `ANY` or `None` as the name, principal or host matches any value.
 * Every binding a filter deletes is printed. The broker must have an
 * authorizer configured (`authorizer.class.name`), otherwise every filter
 * fails with a security-disabled error.
 *
 *     admin_delete_acls topic orders literal User:alice ANY any any
 */

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_delete_acls [-X key=value]... "
                            "(<resource_type> <resource_name> <pattern_type> "
                            "<principal> <host> <operation> <permission_type>)...";

/* Fails with "invalid <what>: \"<text>\"" when `text` parsed to the enum's
 * unknown value. */
static int known(const char *what, const char *text, bool unknown) {
    if (!unknown) {
        return 0;
    }
    char *quoted = admin_debug_string(text);
    admin_usage("invalid %s: %s", what, quoted);
    free(quoted);
    return ADMIN_STOP;
}

static char *upper(const char *text) {
    char *copy = admin_format("%s", text);
    for (char *at = copy; *at != '\0'; at++) {
        *at = (char)toupper((unsigned char)*at);
    }
    return copy;
}

/* `ANY` or `None` matches any name, principal or host: NULL. */
static const char *any_or(const char *text) {
    return strcmp(text, "ANY") != 0 && strcmp(text, "None") != 0 ? text : NULL;
}

static int acl_binding_filter(char **group, kafka_common_acl_AclBindingFilter_t **out) {
    const kafka_common_resource_ResourceType_t *resource_type = kafka_common_resource_ResourceType_from_string(group[0]);
    if (known("resource type", group[0], resource_type == kafka_common_resource_ResourceType_unknown()) != 0) {
        return ADMIN_STOP;
    }
    char *pattern_text = upper(group[2]);
    const kafka_common_resource_PatternType_t *pattern_type = kafka_common_resource_PatternType_from_string(pattern_text);
    free(pattern_text);
    if (known("pattern type", group[2], pattern_type == kafka_common_resource_PatternType_unknown()) != 0) {
        return ADMIN_STOP;
    }
    const kafka_common_acl_AclOperation_t *operation = kafka_common_acl_AclOperation_from_string(group[5]);
    if (known("operation", group[5], operation == kafka_common_acl_AclOperation_unknown()) != 0) {
        return ADMIN_STOP;
    }
    const kafka_common_acl_AclPermissionType_t *permission_type =
        kafka_common_acl_AclPermissionType_from_string(group[6]);
    if (known("permission type", group[6], permission_type == kafka_common_acl_AclPermissionType_unknown()) != 0) {
        return ADMIN_STOP;
    }
    kafka_common_resource_ResourcePatternFilter_t *pattern =
        kafka_common_resource_ResourcePatternFilter_new(resource_type, any_or(group[1]), pattern_type);
    kafka_common_acl_AccessControlEntryFilter_t *entry =
        kafka_common_acl_AccessControlEntryFilter_new(any_or(group[3]), any_or(group[4]), operation, permission_type);
    *out = kafka_common_acl_AclBindingFilter_new(pattern, entry);
    kafka_common_resource_ResourcePatternFilter_destroy(pattern);
    kafka_common_acl_AccessControlEntryFilter_destroy(entry);
    return 0;
}

/* The binding in the command-line format, freed with free(). */
static char *binding_text(const kafka_common_acl_AclBinding_t *binding) {
    const kafka_common_resource_ResourcePattern_t *pattern = kafka_common_acl_AclBinding_pattern(binding);
    const kafka_common_acl_AccessControlEntry_t *entry = kafka_common_acl_AclBinding_entry(binding);
    char *resource_type =
        kafka_common_resource_ResourceType_to_string(kafka_common_resource_ResourcePattern_resource_type(pattern));
    char *pattern_type =
        kafka_common_resource_PatternType_to_string(kafka_common_resource_ResourcePattern_pattern_type(pattern));
    char *operation = kafka_common_acl_AclOperation_to_string(kafka_common_acl_AccessControlEntry_operation(entry));
    char *permission_type =
        kafka_common_acl_AclPermissionType_to_string(kafka_common_acl_AccessControlEntry_permission_type(entry));
    char *text = admin_format("%s %s %s %s %s %s %s", resource_type, kafka_common_resource_ResourcePattern_name(pattern),
                              pattern_type, kafka_common_acl_AccessControlEntry_principal(entry),
                              kafka_common_acl_AccessControlEntry_host(entry), operation, permission_type);
    kafka_string_destroy(resource_type);
    kafka_string_destroy(pattern_type);
    kafka_string_destroy(operation);
    kafka_string_destroy(permission_type);
    return text;
}

static const char *or_any(const char *text) {
    return text != NULL ? text : "ANY";
}

/* The filter in the command-line format, `ANY` standing for a missing field;
 * freed with free(). */
static char *filter_text(const kafka_common_acl_AclBindingFilter_t *filter) {
    const kafka_common_resource_ResourcePatternFilter_t *pattern = kafka_common_acl_AclBindingFilter_pattern_filter(filter);
    const kafka_common_acl_AccessControlEntryFilter_t *entry = kafka_common_acl_AclBindingFilter_entry_filter(filter);
    char *resource_type =
        kafka_common_resource_ResourceType_to_string(kafka_common_resource_ResourcePatternFilter_resource_type(pattern));
    char *pattern_type =
        kafka_common_resource_PatternType_to_string(kafka_common_resource_ResourcePatternFilter_pattern_type(pattern));
    char *operation =
        kafka_common_acl_AclOperation_to_string(kafka_common_acl_AccessControlEntryFilter_operation(entry));
    char *permission_type =
        kafka_common_acl_AclPermissionType_to_string(kafka_common_acl_AccessControlEntryFilter_permission_type(entry));
    char *text = admin_format("%s %s %s %s %s %s %s", resource_type,
                              or_any(kafka_common_resource_ResourcePatternFilter_name(pattern)), pattern_type,
                              or_any(kafka_common_acl_AccessControlEntryFilter_principal(entry)),
                              or_any(kafka_common_acl_AccessControlEntryFilter_host(entry)), operation, permission_type);
    kafka_string_destroy(resource_type);
    kafka_string_destroy(pattern_type);
    kafka_string_destroy(operation);
    kafka_string_destroy(permission_type);
    return text;
}

static void destroy_filters(kafka_List_t *filters) {
    for (int32_t i = 0; i < kafka_List_size(filters); i++) {
        kafka_common_acl_AclBindingFilter_destroy(kafka_List_get(filters, i));
    }
    kafka_List_destroy(filters);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 7, true) != 0) {
        return ADMIN_STOP;
    }
    kafka_List_t *filters = kafka_List_new();
    for (size_t i = 0; i < count; i += 7) {
        kafka_common_acl_AclBindingFilter_t *filter;
        if (acl_binding_filter(&positional[i], &filter) != 0) {
            destroy_filters(filters);
            return ADMIN_STOP;
        }
        kafka_List_add(filters, filter);
    }

    kafka_admin_DeleteAclsResult_t *result = kafka_admin_Admin_delete_acls(admin, filters);
    kafka_Map_t *values = kafka_admin_DeleteAclsResult_values(result);
    for (int32_t i = 0; i < kafka_List_size(filters); i++) {
        kafka_common_acl_AclBindingFilter_t *filter = kafka_List_get(filters, i);
        char *text = filter_text(filter);
        kafka_common_Error_t *error = NULL;
        const kafka_admin_DeleteAclsResult_FilterResults_t *results =
            kafka_common_KafkaFuture_get(kafka_Map_get(values, filter), NULL, &error);
        if (error != NULL) {
            admin_fail(error, "Failed to delete ACLs matching %s", text);
            kafka_common_Error_destroy(error);
            free(text);
            continue;
        }
        kafka_List_t *filter_results = kafka_admin_DeleteAclsResult_FilterResults_values(results);
        printf("Filter %s: %d matching ACLs\n", text, kafka_List_size(filter_results));
        /* Each match is deleted or fails on its own. */
        for (int32_t j = 0; j < kafka_List_size(filter_results); j++) {
            const kafka_admin_DeleteAclsResult_FilterResult_t *filter_result = kafka_List_get(filter_results, j);
            const kafka_common_acl_AclBinding_t *binding = kafka_admin_DeleteAclsResult_FilterResult_binding(filter_result);
            const kafka_common_Error_t *binding_error = kafka_admin_DeleteAclsResult_FilterResult_error(filter_result);
            if (binding != NULL) {
                char *deleted = binding_text(binding);
                if (binding_error == NULL) {
                    printf("  deleted ACL %s\n", deleted);
                } else {
                    admin_fail(binding_error, "Failed to delete ACL %s", deleted);
                }
                free(deleted);
            } else if (binding_error != NULL) {
                admin_fail(binding_error, "Failed to delete an ACL matching %s", text);
            }
        }
        kafka_List_destroy(filter_results);
        free(text);
    }
    kafka_Map_destroy(values);
    kafka_admin_DeleteAclsResult_destroy(result);
    destroy_filters(filters);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
