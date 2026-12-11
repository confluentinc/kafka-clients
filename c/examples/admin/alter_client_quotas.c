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
 * Alters the client quotas of one entity with
 * `kafka_admin_Admin_alter_client_quotas_with_options`.
 *
 * The entity is `type=name[,type=name]`, the entity type being `user`,
 * `client-id` or `ip` and the name `DEFAULT` naming the default entity of that
 * type. Each following `key=value` sets a quota (for example
 * `producer_byte_rate=1048576`) and `key=REMOVE` removes it. With
 * `--validate-only` the broker checks the alteration without applying it.
 *
 *     admin_alter_client_quotas user=alice,client-id=app \
 *         producer_byte_rate=1048576 request_percentage=REMOVE
 *
 * Unlike the Rust example, a NaN value is not sent: the C API reads a NaN as
 * Java's null, which removes the quota, where the Rust example sends the NaN
 * and the broker rejects it (or, before Kafka 4.4, stores it). Once every
 * operation has parsed, so a usage error still exits with code 2, the example
 * refuses it itself, with no client error class, and exits with code 1.
 */

#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_alter_client_quotas [-X key=value]... [--validate-only] "
                            "<entity_type>=<name|DEFAULT>[,<entity_type>=<name|DEFAULT>]... <key>=<value|REMOVE>...";

static int compare_texts(const void *left, const void *right) {
    return strcmp(*(char *const *)left, *(char *const *)right);
}

/* The entity as `type=name[,type=name]`, sorted by type; `<default>` names
 * the default entity of a type. Freed with free(). */
static char *entity_text(const kafka_common_quota_ClientQuotaEntity_t *entity) {
    kafka_Map_t *entries = kafka_common_quota_ClientQuotaEntity_entries(entity);
    size_t count = (size_t)kafka_Map_size(entries);
    char **texts = malloc((count + 1) * sizeof *texts);
    if (texts == NULL) {
        abort();
    }
    size_t len = 1;
    for (size_t i = 0; i < count; i++) {
        const char *name = kafka_Map_value(entries, (int32_t)i);
        texts[i] = admin_format("%s=%s", (const char *)kafka_Map_key(entries, (int32_t)i),
                                name != NULL ? name : "<default>");
        len += strlen(texts[i]) + 1;
    }
    qsort(texts, count, sizeof *texts, compare_texts);
    char *text = malloc(len);
    if (text == NULL) {
        abort();
    }
    text[0] = '\0';
    for (size_t i = 0; i < count; i++) {
        if (i > 0) {
            strcat(text, ",");
        }
        strcat(text, texts[i]);
        free(texts[i]);
    }
    free(texts);
    kafka_Map_destroy(entries);
    return text;
}

/* The entity's entries, `type` to `name` or NULL for the default entity; a
 * later entry of a type replaces an earlier one. */
typedef struct {
    char **types;
    char **names;
    size_t count;
} entries_t;

static void entries_put(entries_t *entries, const char *type, size_t type_len, const char *name) {
    for (size_t i = 0; i < entries->count; i++) {
        if (strlen(entries->types[i]) == type_len && strncmp(entries->types[i], type, type_len) == 0) {
            free(entries->names[i]);
            entries->names[i] = name != NULL ? admin_format("%s", name) : NULL;
            return;
        }
    }
    entries->types = realloc(entries->types, (entries->count + 1) * sizeof *entries->types);
    entries->names = realloc(entries->names, (entries->count + 1) * sizeof *entries->names);
    if (entries->types == NULL || entries->names == NULL) {
        abort();
    }
    entries->types[entries->count] = admin_format("%.*s", (int)type_len, type);
    entries->names[entries->count] = name != NULL ? admin_format("%s", name) : NULL;
    entries->count++;
}

static void entries_free(entries_t *entries) {
    for (size_t i = 0; i < entries->count; i++) {
        free(entries->types[i]);
        free(entries->names[i]);
    }
    free(entries->types);
    free(entries->names);
}

static void destroy_ops(kafka_List_t *ops) {
    for (int32_t i = 0; i < kafka_List_size(ops); i++) {
        kafka_common_quota_ClientQuotaAlteration_Op_destroy(kafka_List_get(ops, i));
    }
    kafka_List_destroy(ops);
}

/* A usage error "invalid <what> \"<text>\": expected <expected>". */
static int invalid(const char *what, const char *text, const char *expected) {
    char *quoted = admin_debug_string(text);
    admin_usage("invalid %s %s: expected %s", what, quoted, expected);
    free(quoted);
    return ADMIN_STOP;
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool validate_only;
    char **positional;
    size_t count;
    if (admin_args_flag(args, "validate-only", &validate_only) != 0 ||
        admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no entity given");
    }
    if (count == 1) {
        return admin_usage("no quota given");
    }

    entries_t entries = {NULL, NULL, 0};
    admin_strings_t specs = admin_comma_list(positional[0]);
    for (size_t i = 0; i < specs.count; i++) {
        const char *equals = strchr(specs.items[i], '=');
        if (equals == NULL) {
            invalid("entity", specs.items[i], "type=name");
            admin_strings_free(&specs);
            entries_free(&entries);
            return ADMIN_STOP;
        }
        entries_put(&entries, specs.items[i], (size_t)(equals - specs.items[i]),
                    strcmp(equals + 1, "DEFAULT") != 0 ? equals + 1 : NULL);
    }
    admin_strings_free(&specs);
    /* The map borrows the strings; ClientQuotaEntity_new copies them. */
    kafka_Map_t *entry_map = kafka_Map_new();
    for (size_t i = 0; i < entries.count; i++) {
        kafka_Map_put(entry_map, entries.types[i], entries.names[i]);
    }
    kafka_common_quota_ClientQuotaEntity_t *entity = kafka_common_quota_ClientQuotaEntity_new(entry_map);
    kafka_Map_destroy(entry_map);
    entries_free(&entries);

    kafka_List_t *ops = kafka_List_new();
    bool has_nan = false;
    for (size_t i = 1; i < count; i++) {
        const char *equals = strchr(positional[i], '=');
        if (equals == NULL) {
            invalid("quota", positional[i], "key=value");
            destroy_ops(ops);
            kafka_common_quota_ClientQuotaEntity_destroy(entity);
            return ADMIN_STOP;
        }
        /* A missing value, NAN, removes the quota. */
        double value = NAN;
        bool remove = strcmp(equals + 1, "REMOVE") == 0;
        if (!remove && admin_parse_f64("quota value", equals + 1, &value) != 0) {
            destroy_ops(ops);
            kafka_common_quota_ClientQuotaEntity_destroy(entity);
            return ADMIN_STOP;
        }
        if (!remove && isnan(value)) {
            /* Refused after every operation has parsed (see the header). */
            has_nan = true;
            continue;
        }
        char *key = admin_format("%.*s", (int)(equals - positional[i]), positional[i]);
        kafka_List_add(ops, kafka_common_quota_ClientQuotaAlteration_Op_new(key, value));
        free(key);
    }
    if (has_nan) {
        char *text = entity_text(entity);
        admin_refuse("Failed to alter client quotas of %s: a NaN quota value cannot be passed to the C API, "
                     "which reads NaN as a removal",
                     text);
        free(text);
        destroy_ops(ops);
        kafka_common_quota_ClientQuotaEntity_destroy(entity);
        return 0;
    }

    kafka_common_quota_ClientQuotaAlteration_t *alteration = kafka_common_quota_ClientQuotaAlteration_new(entity, ops);
    destroy_ops(ops);
    kafka_List_t *alterations = kafka_List_new();
    kafka_List_add(alterations, alteration);
    kafka_admin_AlterClientQuotasOptions_t *options = kafka_admin_AlterClientQuotasOptions_new();
    kafka_admin_AlterClientQuotasOptions_set_validate_only(options, validate_only);
    kafka_admin_AlterClientQuotasResult_t *result =
        kafka_admin_Admin_alter_client_quotas_with_options(admin, alterations, options);
    kafka_admin_AlterClientQuotasOptions_destroy(options);
    kafka_List_destroy(alterations);
    kafka_common_quota_ClientQuotaAlteration_destroy(alteration);

    kafka_Map_t *values = kafka_admin_AlterClientQuotasResult_values(result);
    char *text = entity_text(entity);
    kafka_common_Error_t *error = NULL;
    kafka_common_KafkaFuture_get(kafka_Map_get(values, entity), NULL, &error);
    if (error == NULL) {
        printf("Client quotas of %s %s\n", text, validate_only ? "validated" : "altered");
    } else {
        admin_fail(error, "Failed to alter client quotas of %s", text);
        kafka_common_Error_destroy(error);
    }
    free(text);
    kafka_Map_destroy(values);
    kafka_admin_AlterClientQuotasResult_destroy(result);
    kafka_common_quota_ClientQuotaEntity_destroy(entity);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
