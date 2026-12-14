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
 * Creates ACL bindings with `kafka_admin_Admin_create_acls`.
 *
 * Each binding is seven arguments: the resource type, resource name and
 * pattern type of the resource pattern, then the principal, host, operation
 * and permission type of the access control entry. Enum values are matched
 * by name, ignoring case. The broker must have an authorizer configured
 * (`authorizer.class.name`), otherwise every binding fails with a
 * security-disabled error.
 *
 *     admin_create_acls topic orders literal User:alice '*' read allow
 */

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_create_acls [-X key=value]... "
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

/* "invalid ACL binding: <error>", as a usage error; takes the error. */
static int invalid_binding(kafka_common_Error_t *error) {
    char *text = kafka_common_Error_to_string(error);
    admin_usage("invalid ACL binding: %s", text);
    kafka_string_destroy(text);
    kafka_common_Error_destroy(error);
    return ADMIN_STOP;
}

static int acl_binding(char **group, kafka_common_acl_AclBinding_t **out) {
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
    /* A binding names one specific resource and entry: `any` and `match` are
     * only valid in filters. */
    kafka_common_Error_t *error = NULL;
    kafka_common_resource_ResourcePattern_t *pattern =
        kafka_common_resource_ResourcePattern_new(resource_type, group[1], pattern_type, &error);
    if (error != NULL) {
        return invalid_binding(error);
    }
    kafka_common_acl_AccessControlEntry_t *entry =
        kafka_common_acl_AccessControlEntry_new(group[3], group[4], operation, permission_type, &error);
    if (error != NULL) {
        kafka_common_resource_ResourcePattern_destroy(pattern);
        return invalid_binding(error);
    }
    *out = kafka_common_acl_AclBinding_new(pattern, entry);
    kafka_common_resource_ResourcePattern_destroy(pattern);
    kafka_common_acl_AccessControlEntry_destroy(entry);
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

static void destroy_bindings(kafka_List_t *bindings) {
    for (int32_t i = 0; i < kafka_List_size(bindings); i++) {
        kafka_common_acl_AclBinding_destroy(kafka_List_get(bindings, i));
    }
    kafka_List_destroy(bindings);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 7, true) != 0) {
        return ADMIN_STOP;
    }
    kafka_List_t *bindings = kafka_List_new();
    for (size_t i = 0; i < count; i += 7) {
        kafka_common_acl_AclBinding_t *binding;
        if (acl_binding(&positional[i], &binding) != 0) {
            destroy_bindings(bindings);
            return ADMIN_STOP;
        }
        kafka_List_add(bindings, binding);
    }

    kafka_admin_CreateAclsResult_t *result = kafka_admin_Admin_create_acls(admin, bindings);
    kafka_Map_t *values = kafka_admin_CreateAclsResult_values(result);
    for (int32_t i = 0; i < kafka_List_size(bindings); i++) {
        kafka_common_acl_AclBinding_t *binding = kafka_List_get(bindings, i);
        char *text = binding_text(binding);
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_get(kafka_Map_get(values, binding), NULL, &error);
        if (error == NULL) {
            printf("Created ACL %s\n", text);
        } else {
            admin_fail(error, "Failed to create ACL %s", text);
            kafka_common_Error_destroy(error);
        }
        free(text);
    }
    kafka_Map_destroy(values);
    kafka_admin_CreateAclsResult_destroy(result);
    destroy_bindings(bindings);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
