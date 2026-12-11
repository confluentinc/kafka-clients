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
 * Describes client quotas with `kafka_admin_Admin_describe_client_quotas`.
 *
 * The filter is a sequence of `<entity_type> <name>` pairs, the entity type
 * being `user`, `client-id` or `ip`; the name `DEFAULT` matches the default
 * entity of that type and `ANY` any named entity of it. Without pairs every
 * configured entity is described. With `--strict` only entities made of
 * exactly the given types match; otherwise entities with further types do too.
 *
 *     admin_describe_client_quotas user alice client-id ANY
 */

#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_describe_client_quotas [-X key=value]... [--strict] [<entity_type> <name|DEFAULT|ANY>]...";

/* `value` as Rust's `{}` prints an f64: the shortest digits that read back
 * as the same value, never in exponent notation (`1024`, `0.5`, `NaN`,
 * `inf`); freed with free(). */
static char *format_f64(double value) {
    if (isnan(value)) {
        return admin_format("%s", "NaN");
    }
    if (isinf(value)) {
        return admin_format("%s", value < 0 ? "-inf" : "inf");
    }
    char scientific[40];
    for (int precision = 1; precision <= 17; precision++) {
        snprintf(scientific, sizeof scientific, "%.*e", precision - 1, value);
        if (strtod(scientific, NULL) == value) {
            break;
        }
    }
    /* scientific is [-]d[.ddd]e[+-]xx: collect the digits and the exponent. */
    bool negative = scientific[0] == '-';
    char digits[20];
    size_t count = 0;
    const char *at = scientific + (negative ? 1 : 0);
    for (; *at != 'e'; at++) {
        if (*at != '.') {
            digits[count++] = *at;
        }
    }
    int exponent = atoi(at + 1);
    while (count > 1 && digits[count - 1] == '0') {
        count--;
    }
    if (count == 1 && digits[0] == '0') {
        return admin_format("%s", negative ? "-0" : "0");
    }
    /* The value is 0.digits * 10^(exponent + 1). */
    int point = exponent + 1;
    size_t size = count + (size_t)abs(point) + 4;
    char *text = malloc(size);
    if (text == NULL) {
        abort();
    }
    char *out = text;
    if (negative) {
        *out++ = '-';
    }
    if (point <= 0) {
        *out++ = '0';
        *out++ = '.';
        for (int i = 0; i < -point; i++) {
            *out++ = '0';
        }
        memcpy(out, digits, count);
        out += count;
    } else if ((size_t)point >= count) {
        memcpy(out, digits, count);
        out += count;
        for (size_t i = count; i < (size_t)point; i++) {
            *out++ = '0';
        }
    } else {
        memcpy(out, digits, (size_t)point);
        out += point;
        *out++ = '.';
        memcpy(out, digits + point, count - (size_t)point);
        out += count - (size_t)point;
    }
    *out = '\0';
    return text;
}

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

/* "<key>=<value>, ..." of a quota map, sorted; freed with free(). */
static char *quotas_text(const kafka_Map_t *quotas) {
    size_t count = (size_t)kafka_Map_size(quotas);
    char **texts = malloc((count + 1) * sizeof *texts);
    if (texts == NULL) {
        abort();
    }
    size_t len = 1;
    for (size_t i = 0; i < count; i++) {
        char *value = format_f64(*(const double *)kafka_Map_value(quotas, (int32_t)i));
        texts[i] = admin_format("%s=%s", (const char *)kafka_Map_key(quotas, (int32_t)i), value);
        free(value);
        len += strlen(texts[i]) + 2;
    }
    qsort(texts, count, sizeof *texts, compare_texts);
    char *text = malloc(len);
    if (text == NULL) {
        abort();
    }
    text[0] = '\0';
    for (size_t i = 0; i < count; i++) {
        if (i > 0) {
            strcat(text, ", ");
        }
        strcat(text, texts[i]);
        free(texts[i]);
    }
    free(texts);
    return text;
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool strict;
    char **positional;
    size_t count;
    if (admin_args_flag(args, "strict", &strict) != 0 || admin_args_positional(args, &positional, &count) != 0 ||
        admin_groups(count, 2, false) != 0) {
        return ADMIN_STOP;
    }
    kafka_List_t *components = kafka_List_new();
    for (size_t i = 0; i < count; i += 2) {
        kafka_common_quota_ClientQuotaFilterComponent_t *component;
        if (strcmp(positional[i + 1], "DEFAULT") == 0) {
            component = kafka_common_quota_ClientQuotaFilterComponent_of_default_entity(positional[i]);
        } else if (strcmp(positional[i + 1], "ANY") == 0) {
            component = kafka_common_quota_ClientQuotaFilterComponent_of_entity_type(positional[i]);
        } else {
            component = kafka_common_quota_ClientQuotaFilterComponent_of_entity(positional[i], positional[i + 1]);
        }
        kafka_List_add(components, component);
    }
    kafka_common_quota_ClientQuotaFilter_t *filter;
    if (count == 0 && !strict) {
        filter = kafka_common_quota_ClientQuotaFilter_all();
    } else if (!strict) {
        filter = kafka_common_quota_ClientQuotaFilter_contains(components);
    } else {
        filter = kafka_common_quota_ClientQuotaFilter_contains_only(components);
    }
    for (int32_t i = 0; i < kafka_List_size(components); i++) {
        kafka_common_quota_ClientQuotaFilterComponent_destroy(kafka_List_get(components, i));
    }
    kafka_List_destroy(components);

    kafka_admin_DescribeClientQuotasResult_t *result = kafka_admin_Admin_describe_client_quotas(admin, filter);
    kafka_common_quota_ClientQuotaFilter_destroy(filter);
    kafka_common_Error_t *error = NULL;
    const kafka_Map_t *entities =
        kafka_common_KafkaFuture_get(kafka_admin_DescribeClientQuotasResult_entities(result), NULL, &error);
    if (error != NULL) {
        kafka_admin_DescribeClientQuotasResult_destroy(result);
        return admin_error(error);
    }
    size_t size = (size_t)kafka_Map_size(entities);
    char **lines = malloc((size + 1) * sizeof *lines);
    if (lines == NULL) {
        abort();
    }
    for (size_t i = 0; i < size; i++) {
        char *entity = entity_text(kafka_Map_key(entities, (int32_t)i));
        char *quotas = quotas_text(kafka_Map_value(entities, (int32_t)i));
        lines[i] = admin_format("%s: %s", entity, quotas);
        free(entity);
        free(quotas);
    }
    qsort(lines, size, sizeof *lines, compare_texts);
    for (size_t i = 0; i < size; i++) {
        printf("%s\n", lines[i]);
        free(lines[i]);
    }
    free(lines);
    printf("%zu entities match\n", size);
    kafka_admin_DescribeClientQuotasResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
