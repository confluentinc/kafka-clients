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

/* The helpers shared by the admin examples; see common.h. */

#include "common.h"

#include <ctype.h>
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "debug_string.h"

/* An option given as `--name` (value NULL) or `--name=value`. */
typedef struct {
    char *name;
    const char *value;
    bool taken;
} admin_option_t;

typedef struct {
    char *key;
    char *value;
} admin_property_t;

struct admin_args {
    admin_property_t *config;
    size_t config_count;
    admin_option_t *options;
    size_t option_count;
    char **positional;
    size_t positional_count;
};

/* Why the example stopped early. */
enum admin_outcome { ADMIN_OUTCOME_NONE, ADMIN_OUTCOME_HELP, ADMIN_OUTCOME_USAGE, ADMIN_OUTCOME_ERROR };

static enum admin_outcome outcome = ADMIN_OUTCOME_NONE;
/* The usage message of ADMIN_OUTCOME_USAGE. */
static char *usage_message = NULL;
/* The client error of ADMIN_OUTCOME_ERROR, owned. */
static kafka_common_Error_t *stop_error = NULL;
/* Set by admin_fail when one of several operations fails, so the example still
 * reports the others and exits with code 1 at the end. */
static bool any_failed = false;
/* The strings admin_owned keeps until the example ends, freed with
 * kafka_string_destroy. */
static char **owned_strings = NULL;
static size_t owned_count = 0;
/* The strings admin_kept keeps until the example ends, freed with free(). */
static char **kept_strings = NULL;
static size_t kept_count = 0;

static void *checked(void *pointer) {
    if (pointer == NULL) {
        fputs("out of memory\n", stderr);
        abort();
    }
    return pointer;
}

static char *vformat(const char *format, va_list args) {
    va_list copy;
    va_copy(copy, args);
    int len = vsnprintf(NULL, 0, format, copy);
    va_end(copy);
    if (len < 0) {
        abort();
    }
    char *text = checked(malloc((size_t)len + 1));
    vsnprintf(text, (size_t)len + 1, format, args);
    return text;
}

char *admin_format(const char *format, ...) {
    va_list args;
    va_start(args, format);
    char *text = vformat(format, args);
    va_end(args);
    return text;
}

static char *duplicate(const char *text) {
    return strcpy(checked(malloc(strlen(text) + 1)), text);
}

const char *admin_owned(char *text) {
    owned_strings = checked(realloc(owned_strings, (owned_count + 1) * sizeof *owned_strings));
    owned_strings[owned_count++] = text;
    return text;
}

const char *admin_kept(char *text) {
    kept_strings = checked(realloc(kept_strings, (kept_count + 1) * sizeof *kept_strings));
    kept_strings[kept_count++] = text;
    return text;
}

int admin_usage(const char *format, ...) {
    va_list args;
    va_start(args, format);
    free(usage_message);
    usage_message = vformat(format, args);
    va_end(args);
    outcome = ADMIN_OUTCOME_USAGE;
    return ADMIN_STOP;
}

int admin_error(kafka_common_Error_t *error) {
    kafka_common_Error_destroy(stop_error);
    stop_error = error;
    outcome = ADMIN_OUTCOME_ERROR;
    return ADMIN_STOP;
}

/* A growable string. */
typedef struct {
    char *text;
    size_t len;
} admin_buffer_t;

static void append(admin_buffer_t *buffer, const char *text) {
    size_t add = strlen(text);
    buffer->text = checked(realloc(buffer->text, buffer->len + add + 1));
    memcpy(buffer->text + buffer->len, text, add + 1);
    buffer->len += add;
}

char *admin_describe(const kafka_common_Error_t *error) {
    admin_buffer_t buffer = {NULL, 0};
    char *text = kafka_common_Error_to_string(error);
    append(&buffer, text);
    kafka_string_destroy(text);
    for (const kafka_common_Error_t *cause = kafka_common_Error_source(error); cause != NULL;
         cause = kafka_common_Error_source(cause)) {
        text = kafka_common_Error_to_string(cause);
        append(&buffer, " (caused by: ");
        append(&buffer, text);
        append(&buffer, ")");
        kafka_string_destroy(text);
    }
    return buffer.text;
}

void admin_fail(const kafka_common_Error_t *error, const char *format, ...) {
    any_failed = true;
    va_list args;
    va_start(args, format);
    char *message = vformat(format, args);
    va_end(args);
    char *description = admin_describe(error);
    fprintf(stderr, "%s: %s\n", message, description);
    free(description);
    free(message);
}

void admin_refuse(const char *format, ...) {
    any_failed = true;
    va_list args;
    va_start(args, format);
    char *message = vformat(format, args);
    va_end(args);
    fprintf(stderr, "%s\n", message);
    free(message);
}

static void set_property(admin_args_t *args, const char *key, size_t key_len, const char *value) {
    for (size_t i = 0; i < args->config_count; i++) {
        if (strlen(args->config[i].key) == key_len && strncmp(args->config[i].key, key, key_len) == 0) {
            free(args->config[i].value);
            args->config[i].value = duplicate(value);
            return;
        }
    }
    args->config = checked(realloc(args->config, (args->config_count + 1) * sizeof *args->config));
    char *owned_key = checked(malloc(key_len + 1));
    memcpy(owned_key, key, key_len);
    owned_key[key_len] = '\0';
    args->config[args->config_count].key = owned_key;
    args->config[args->config_count].value = duplicate(value);
    args->config_count++;
}

static void push_option(admin_args_t *args, const char *name, size_t name_len, const char *value) {
    args->options = checked(realloc(args->options, (args->option_count + 1) * sizeof *args->options));
    char *owned_name = checked(malloc(name_len + 1));
    memcpy(owned_name, name, name_len);
    owned_name[name_len] = '\0';
    args->options[args->option_count].name = owned_name;
    args->options[args->option_count].value = value;
    args->options[args->option_count].taken = false;
    args->option_count++;
}

static void push_positional(admin_args_t *args, char *arg) {
    args->positional = checked(realloc(args->positional, (args->positional_count + 1) * sizeof *args->positional));
    args->positional[args->positional_count++] = arg;
}

static int parse_args(int argc, char **argv, admin_args_t *args) {
    for (int i = 1; i < argc; i++) {
        char *arg = argv[i];
        if (strcmp(arg, "--") == 0) {
            for (i++; i < argc; i++) {
                push_positional(args, argv[i]);
            }
            break;
        } else if (strcmp(arg, "--help") == 0) {
            outcome = ADMIN_OUTCOME_HELP;
            return ADMIN_STOP;
        } else if (strcmp(arg, "-X") == 0) {
            /* Not repeated in the error: it may be a secret such as `sasl.jaas.config`. */
            if (i + 1 >= argc) {
                return admin_usage("-X needs a key=value argument");
            }
            const char *property = argv[++i];
            const char *equals = strchr(property, '=');
            if (equals == NULL) {
                return admin_usage("-X needs a key=value argument");
            }
            set_property(args, property, (size_t)(equals - property), equals + 1);
        } else if (strncmp(arg, "--", 2) == 0) {
            const char *option = arg + 2;
            const char *equals = strchr(option, '=');
            if (equals != NULL) {
                push_option(args, option, (size_t)(equals - option), equals + 1);
            } else {
                push_option(args, option, strlen(option), NULL);
            }
        } else {
            push_positional(args, arg);
        }
    }
    return 0;
}

int admin_args_flag(admin_args_t *args, const char *name, bool *out) {
    *out = false;
    for (size_t i = 0; i < args->option_count; i++) {
        admin_option_t *option = &args->options[i];
        if (option->taken || strcmp(option->name, name) != 0) {
            continue;
        }
        option->taken = true;
        if (option->value != NULL) {
            return admin_usage("--%s takes no value", name);
        }
        *out = true;
    }
    return 0;
}

int admin_args_value(admin_args_t *args, const char *name, const char **out) {
    *out = NULL;
    bool missing = false;
    for (size_t i = 0; i < args->option_count; i++) {
        admin_option_t *option = &args->options[i];
        if (option->taken || strcmp(option->name, name) != 0) {
            continue;
        }
        option->taken = true;
        if (option->value == NULL) {
            missing = true;
        }
        *out = option->value;
    }
    if (missing) {
        *out = NULL;
        return admin_usage("--%s needs a value: --%s=...", name, name);
    }
    return 0;
}

int admin_args_values(admin_args_t *args, const char *name, const char ***out, size_t *count) {
    *out = NULL;
    *count = 0;
    const char **values = NULL;
    size_t found = 0;
    bool missing = false;
    for (size_t i = 0; i < args->option_count; i++) {
        admin_option_t *option = &args->options[i];
        if (option->taken || strcmp(option->name, name) != 0) {
            continue;
        }
        option->taken = true;
        if (option->value == NULL) {
            missing = true;
            continue;
        }
        values = checked(realloc(values, (found + 1) * sizeof *values));
        values[found++] = option->value;
    }
    if (missing) {
        free(values);
        return admin_usage("--%s needs a value: --%s=...", name, name);
    }
    *out = values;
    *count = found;
    return 0;
}

int admin_args_positional(admin_args_t *args, char ***out, size_t *count) {
    for (size_t i = 0; i < args->option_count; i++) {
        if (!args->options[i].taken) {
            /* Not repeated in the error: it may be a secret, such as a password
             * that starts with `--`. */
            return admin_usage("unknown option; an argument that starts with -- goes after a bare --");
        }
    }
    *out = args->positional;
    *count = args->positional_count;
    return 0;
}

static void free_args(admin_args_t *args) {
    for (size_t i = 0; i < args->config_count; i++) {
        free(args->config[i].key);
        free(args->config[i].value);
    }
    free(args->config);
    for (size_t i = 0; i < args->option_count; i++) {
        free(args->options[i].name);
    }
    free(args->options);
    free(args->positional);
}

static void append_piece(void *context, const char *piece, size_t len) {
    admin_buffer_t *buffer = context;
    buffer->text = checked(realloc(buffer->text, buffer->len + len + 1));
    memcpy(buffer->text + buffer->len, piece, len);
    buffer->len += len;
    buffer->text[buffer->len] = '\0';
}

char *admin_debug_string(const char *text) {
    admin_buffer_t buffer = {NULL, 0};
    debug_string_write(text, append_piece, &buffer);
    return buffer.text;
}

static int invalid(const char *what, const char *text) {
    char *quoted = admin_debug_string(text);
    admin_usage("invalid %s: %s", what, quoted);
    free(quoted);
    return ADMIN_STOP;
}

/* An integer as Rust's `FromStr` reads it: an optional sign, then only ASCII
 * digits, within [min, max]. */
static bool parse_integer(const char *text, int64_t min, int64_t max, int64_t *out) {
    const char *digits = text;
    bool negative = false;
    if (*digits == '+' || *digits == '-') {
        negative = *digits == '-';
        digits++;
    }
    if (*digits == '\0') {
        return false;
    }
    /* Accumulated as a negative number, whose range is the larger. */
    int64_t value = 0;
    for (const char *at = digits; *at != '\0'; at++) {
        if (*at < '0' || *at > '9') {
            return false;
        }
        int digit = *at - '0';
        if (value < (INT64_MIN + digit) / 10) {
            return false;
        }
        value = value * 10 - digit;
    }
    if (!negative) {
        if (value == INT64_MIN) {
            return false;
        }
        value = -value;
    }
    if (value < min || value > max) {
        return false;
    }
    *out = value;
    return true;
}

int admin_parse_i16(const char *what, const char *text, int16_t *out) {
    int64_t value;
    if (!parse_integer(text, INT16_MIN, INT16_MAX, &value)) {
        return invalid(what, text);
    }
    *out = (int16_t)value;
    return 0;
}

int admin_parse_i32(const char *what, const char *text, int32_t *out) {
    int64_t value;
    if (!parse_integer(text, INT32_MIN, INT32_MAX, &value)) {
        return invalid(what, text);
    }
    *out = (int32_t)value;
    return 0;
}

int admin_parse_i64(const char *what, const char *text, int64_t *out) {
    int64_t value;
    if (!parse_integer(text, INT64_MIN, INT64_MAX, &value)) {
        return invalid(what, text);
    }
    *out = value;
    return 0;
}

static bool equals_ignore_case(const char *text, const char *word) {
    for (; *text != '\0' && *word != '\0'; text++, word++) {
        if (tolower((unsigned char)*text) != *word) {
            return false;
        }
    }
    return *text == '\0' && *word == '\0';
}

/* Whether `text` is a float as Rust's `f64::from_str` reads it: an optional
 * sign, then `inf`, `infinity` or `nan` in any case, or decimal digits with an
 * optional point and exponent. */
static bool is_float(const char *text) {
    const char *at = text;
    if (*at == '+' || *at == '-') {
        at++;
    }
    if (equals_ignore_case(at, "inf") || equals_ignore_case(at, "infinity") || equals_ignore_case(at, "nan")) {
        return true;
    }
    size_t digits = 0;
    while (isdigit((unsigned char)*at)) {
        at++;
        digits++;
    }
    if (*at == '.') {
        at++;
        while (isdigit((unsigned char)*at)) {
            at++;
            digits++;
        }
    }
    if (digits == 0) {
        return false;
    }
    if (*at == 'e' || *at == 'E') {
        at++;
        if (*at == '+' || *at == '-') {
            at++;
        }
        if (!isdigit((unsigned char)*at)) {
            return false;
        }
        while (isdigit((unsigned char)*at)) {
            at++;
        }
    }
    return *at == '\0';
}

int admin_parse_f64(const char *what, const char *text, double *out) {
    if (!is_float(text)) {
        return invalid(what, text);
    }
    /* Out of range, strtod returns ±HUGE_VAL or 0, as Rust rounds to ±inf or 0. */
    *out = strtod(text, NULL);
    return 0;
}

int admin_choose(const char *what, const char *text, const char *const *names, size_t count, size_t *out) {
    char *wanted = duplicate(text);
    for (char *at = wanted; *at != '\0'; at++) {
        *at = *at == '-' ? '_' : (char)tolower((unsigned char)*at);
    }
    for (size_t i = 0; i < count; i++) {
        if (strcmp(names[i], wanted) == 0) {
            free(wanted);
            *out = i;
            return 0;
        }
    }
    free(wanted);
    admin_buffer_t expected = {NULL, 0};
    append(&expected, "");
    for (size_t i = 0; i < count; i++) {
        if (i > 0) {
            append(&expected, ", ");
        }
        append(&expected, names[i]);
    }
    char *quoted = admin_debug_string(text);
    admin_usage("invalid %s: %s, expected one of %s", what, quoted, expected.text);
    free(quoted);
    free(expected.text);
    return ADMIN_STOP;
}

int admin_groups(size_t count, size_t size, bool required) {
    if (count % size != 0 || (required && count == 0)) {
        return admin_usage("expected arguments in groups of %zu", size);
    }
    return 0;
}

int admin_topic_partition(char **group, kafka_common_TopicPartition_t **out) {
    int32_t partition;
    if (admin_parse_i32("partition", group[1], &partition) != 0) {
        return ADMIN_STOP;
    }
    *out = kafka_common_TopicPartition_new(group[0], partition);
    return 0;
}

bool admin_same_partition(const kafka_common_TopicPartition_t *a, const kafka_common_TopicPartition_t *b) {
    return strcmp(kafka_common_TopicPartition_topic(a), kafka_common_TopicPartition_topic(b)) == 0 &&
           kafka_common_TopicPartition_partition(a) == kafka_common_TopicPartition_partition(b);
}

void admin_topic_partitions_destroy(kafka_List_t *list) {
    if (list == NULL) {
        return;
    }
    for (int32_t i = 0; i < kafka_List_size(list); i++) {
        kafka_common_TopicPartition_destroy(kafka_List_get(list, i));
    }
    kafka_List_destroy(list);
}

int admin_topic_partitions(char **args, size_t count, bool required, kafka_List_t **out) {
    *out = NULL;
    if (admin_groups(count, 2, required) != 0) {
        return ADMIN_STOP;
    }
    kafka_List_t *list = kafka_List_new();
    for (size_t i = 0; i < count; i += 2) {
        kafka_common_TopicPartition_t *partition;
        if (admin_topic_partition(&args[i], &partition) != 0) {
            admin_topic_partitions_destroy(list);
            return ADMIN_STOP;
        }
        kafka_List_add(list, partition);
    }
    *out = list;
    return 0;
}

admin_strings_t admin_comma_list(const char *text) {
    admin_strings_t strings = {NULL, 0};
    const char *start = text;
    for (;;) {
        const char *end = strchr(start, ',');
        size_t len = end != NULL ? (size_t)(end - start) : strlen(start);
        if (len > 0) {
            char *item = checked(malloc(len + 1));
            memcpy(item, start, len);
            item[len] = '\0';
            strings.items = checked(realloc(strings.items, (strings.count + 1) * sizeof *strings.items));
            strings.items[strings.count++] = item;
        }
        if (end == NULL) {
            return strings;
        }
        start = end + 1;
    }
}

void admin_strings_free(admin_strings_t *strings) {
    for (size_t i = 0; i < strings->count; i++) {
        free(strings->items[i]);
    }
    free(strings->items);
    strings->items = NULL;
    strings->count = 0;
}

char *admin_to_hex(const uint8_t *bytes, size_t len) {
    char *text = checked(malloc(len * 2 + 1));
    for (size_t i = 0; i < len; i++) {
        snprintf(text + i * 2, 3, "%02x", bytes[i]);
    }
    text[len * 2] = '\0';
    return text;
}

static int hex_digit(char c) {
    if (c >= '0' && c <= '9') {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
    }
    if (c >= 'A' && c <= 'F') {
        return c - 'A' + 10;
    }
    return -1;
}

int admin_from_hex(const char *text, uint8_t **out, size_t *len) {
    size_t text_len = strlen(text);
    bool ascii = true;
    for (size_t i = 0; i < text_len; i++) {
        ascii = ascii && (unsigned char)text[i] < 0x80;
    }
    if (text_len % 2 != 0 || !ascii) {
        return admin_usage("invalid hex string");
    }
    uint8_t *bytes = checked(malloc(text_len / 2 + 1));
    for (size_t i = 0; i < text_len; i += 2) {
        /* As Rust's `u8::from_str_radix`, which also takes a leading `+`. */
        int high = text[i] == '+' ? 0 : hex_digit(text[i]);
        int low = hex_digit(text[i + 1]);
        if (high < 0 || low < 0) {
            free(bytes);
            return admin_usage("invalid hex string");
        }
        bytes[i / 2] = (uint8_t)(high * 16 + low);
    }
    *out = bytes;
    *len = text_len / 2;
    return 0;
}

static kafka_admin_Admin_t *create_admin(const admin_args_t *args, kafka_common_Error_t **error) {
    const char *bootstrap_servers = getenv("KAFKA_BOOTSTRAP_SERVERS");
    if (bootstrap_servers == NULL) {
        bootstrap_servers = "localhost:9092";
    }
    /* The map borrows the strings; AdminClientConfig_new copies them. */
    kafka_Map_t *props = kafka_Map_new();
    bool bootstrap_given = false;
    for (size_t i = 0; i < args->config_count; i++) {
        bootstrap_given = bootstrap_given || strcmp(args->config[i].key, "bootstrap.servers") == 0;
        kafka_Map_put(props, args->config[i].key, args->config[i].value);
    }
    if (!bootstrap_given) {
        kafka_Map_put(props, "bootstrap.servers", (void *)bootstrap_servers);
    }
    kafka_admin_AdminClientConfig_t *config = kafka_admin_AdminClientConfig_new(props, error);
    kafka_Map_destroy(props);
    if (*error != NULL) {
        return NULL;
    }
    kafka_admin_Admin_t *admin = kafka_admin_AdminClient_create(config, error);
    kafka_admin_AdminClientConfig_destroy(config);
    return admin;
}

int admin_main(int argc, char **argv, const char *usage_text, admin_run_fn run) {
    /* Line-buffered even when piped, as Rust's stdout is. */
    setvbuf(stdout, NULL, _IOLBF, 0);
    admin_args_t args = {0};
    if (parse_args(argc, argv, &args) == 0) {
        kafka_common_Error_t *error = NULL;
        kafka_admin_Admin_t *admin = create_admin(&args, &error);
        if (error != NULL) {
            admin_error(error);
        } else {
            run(admin, &args);
            kafka_admin_Admin_close(admin, NULL);
            /* _destroy runs no callback: run those the close left queued first. */
            kafka_admin_Admin__execute_callbacks(admin);
            kafka_admin_Admin_destroy(admin);
        }
    }
    free_args(&args);
    for (size_t i = 0; i < owned_count; i++) {
        kafka_string_destroy(owned_strings[i]);
    }
    free(owned_strings);
    for (size_t i = 0; i < kept_count; i++) {
        free(kept_strings[i]);
    }
    free(kept_strings);

    int code = 0;
    switch (outcome) {
    case ADMIN_OUTCOME_NONE:
        code = any_failed ? 1 : 0;
        break;
    case ADMIN_OUTCOME_HELP:
        printf("%s\n", usage_text);
        break;
    case ADMIN_OUTCOME_USAGE:
        fprintf(stderr, "%s\n\n%s\n", usage_message, usage_text);
        code = 2;
        break;
    case ADMIN_OUTCOME_ERROR: {
        char *description = admin_describe(stop_error);
        fprintf(stderr, "Error: %s\n", description);
        free(description);
        code = 1;
        break;
    }
    }
    free(usage_message);
    kafka_common_Error_destroy(stop_error);
    return code;
}
