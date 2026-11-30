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
 * Describes the ACL bindings that match one filter with
 * `kafka_admin_Admin_describe_acls`.
 *
 * The filter is seven arguments: resource type, resource name, pattern type,
 * principal, host, operation and permission type. Enum values are matched by
 * name, ignoring case, and accept `any`; the pattern type also accepts
 * `match`, which matches every binding that applies to the named resource
 * (literal, wildcard and prefixed). `ANY` or `None` as the name, principal or
 * host matches any value. The broker must have an authorizer configured
 * (`authorizer.class.name`), otherwise the call fails with a security-disabled
 * error.
 *
 *     admin_describe_acls topic orders match ANY ANY any any
 */

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_acls [-X key=value]... "
                            "<resource_type> <resource_name> <pattern_type> "
                            "<principal> <host> <operation> <permission_type>";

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

static int compare_texts(const void *left, const void *right) {
    return strcmp(*(char *const *)left, *(char *const *)right);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count != 7) {
        return admin_usage("expected exactly one filter of 7 arguments");
    }
    kafka_common_acl_AclBindingFilter_t *filter;
    if (acl_binding_filter(positional, &filter) != 0) {
        return ADMIN_STOP;
    }

    kafka_admin_DescribeAclsResult_t *result = kafka_admin_Admin_describe_acls(admin, filter);
    kafka_common_acl_AclBindingFilter_destroy(filter);
    kafka_common_Error_t *error = NULL;
    const kafka_List_t *bindings = kafka_common_KafkaFuture_get(kafka_admin_DescribeAclsResult_values(result), NULL, &error);
    if (error != NULL) {
        kafka_admin_DescribeAclsResult_destroy(result);
        return admin_error(error);
    }
    size_t size = (size_t)kafka_List_size(bindings);
    char **texts = malloc((size + 1) * sizeof *texts);
    if (texts == NULL) {
        abort();
    }
    for (size_t i = 0; i < size; i++) {
        texts[i] = binding_text(kafka_List_get(bindings, (int32_t)i));
    }
    qsort(texts, size, sizeof *texts, compare_texts);
    for (size_t i = 0; i < size; i++) {
        printf("ACL %s\n", texts[i]);
        free(texts[i]);
    }
    free(texts);
    printf("%zu ACLs match\n", size);
    kafka_admin_DescribeAclsResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
