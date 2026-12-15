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
 * Helpers shared by the admin examples: argument parsing, client creation and
 * the exit-code convention. Each example is linked with common.c.
 *
 * Command line: `[-X key=value]... [--flag | --name=value]... <positional>...`.
 * `--help` prints the usage text. A bare `--` ends the options: every argument
 * after it is positional, so a value that starts with `--`, such as a
 * password, can be given.
 * `-X` sets a client configuration property (librdkafka's convention), for
 * example `-X security.protocol=SASL_PLAINTEXT`. The bootstrap servers come
 * from `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`) unless `-X
 * bootstrap.servers=...` is given.
 *
 * Exit codes: 0 when everything succeeded, 1 when the client could not be
 * created or any requested operation failed, 2 on a usage error.
 *
 * The helpers that can stop the example return 0 on success and
 * `ADMIN_STOP` once they have recorded why it stops (a usage error or a client
 * error); `run` returns `ADMIN_STOP` in turn, and `admin_main` reports it.
 */

#ifndef CONFLUENT_KAFKA_C_EXAMPLES_ADMIN_COMMON_H
#define CONFLUENT_KAFKA_C_EXAMPLES_ADMIN_COMMON_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "confluent_kafka.h"

/* Returned by `run` and the helpers once the example has to stop. */
#define ADMIN_STOP (-1)

/* The parsed command line. */
typedef struct admin_args admin_args_t;

/* The body of an example: runs against `admin` with the parsed command line. */
typedef int (*admin_run_fn)(const kafka_admin_Admin_t *admin, admin_args_t *args);

/*
 * Parses the command line, creates the admin client, runs the example and
 * closes the client, returning the exit code described above.
 */
int admin_main(int argc, char **argv, const char *usage_text, admin_run_fn run);

/* Records a usage failure with the printf-style message; returns ADMIN_STOP. */
int admin_usage(const char *format, ...) __attribute__((format(printf, 1, 2)));

/* Records the client error that ends the example, taking ownership of it;
 * returns ADMIN_STOP. */
int admin_error(kafka_common_Error_t *error);

/* Prints a per-key failure to stderr as "<message>: <error>" and makes the
 * example exit with code 1. Does not take ownership of `error`. */
void admin_fail(const kafka_common_Error_t *error, const char *format, ...)
    __attribute__((format(printf, 2, 3)));

/* Prints a failure the example itself decides on, where no client call failed,
 * to stderr as "<message>" and makes the example exit with code 1. */
void admin_refuse(const char *format, ...) __attribute__((format(printf, 1, 2)));

/* The error's text followed by its causes, " (caused by: ...)" each; freed
 * with free(). */
char *admin_describe(const kafka_common_Error_t *error);

/* Takes the boolean option `--name`. */
int admin_args_flag(admin_args_t *args, const char *name, bool *out);

/* Takes the option `--name=value`, if given (NULL otherwise); the last one wins.
 * The value is borrowed from the command line. */
int admin_args_value(admin_args_t *args, const char *name, const char **out);

/* Takes every `--name=value` option, in command-line order. The array is
 * freed with free() (NULL when there are none); the values are borrowed from
 * the command line. */
int admin_args_values(admin_args_t *args, const char *name, const char ***out, size_t *count);

/* Returns the positional arguments, failing on any option not taken before.
 * The array and its strings are borrowed from the command line. */
int admin_args_positional(admin_args_t *args, char ***out, size_t *count);

/* `text` as Rust's `{:?}` prints a string (debug_string.h, which says which
 * non-ASCII characters it escapes); freed with free(). */
char *admin_debug_string(const char *text);

/* Parses `text` as a Rust `FromStr` does, naming `what` in the usage error
 * "invalid <what>: \"<text>\"". */
int admin_parse_i16(const char *what, const char *text, int16_t *out);
int admin_parse_i32(const char *what, const char *text, int32_t *out);
int admin_parse_i64(const char *what, const char *text, int64_t *out);
int admin_parse_f64(const char *what, const char *text, double *out);

/* Picks the index of the name matching `text`, ignoring case and treating `-`
 * as `_`. */
int admin_choose(const char *what, const char *text, const char *const *names, size_t count, size_t *out);

/* Fails when `count` arguments do not divide into groups of `size` or, with
 * `required`, when there are none. */
int admin_groups(size_t count, size_t size, bool required);

/* Parses `<topic> <partition>` at `group[0]`, `group[1]`; the handle is owned
 * by the caller. */
int admin_topic_partition(char **group, kafka_common_TopicPartition_t **out);

/* Parses a sequence of `<topic> <partition>` pairs into a list of owned
 * TopicPartition handles; free it with admin_topic_partitions_destroy. */
int admin_topic_partitions(char **args, size_t count, bool required, kafka_List_t **out);

/* Whether two partitions have the same topic and partition, as Rust's `==`
 * on TopicPartition. */
bool admin_same_partition(const kafka_common_TopicPartition_t *a, const kafka_common_TopicPartition_t *b);

/* Frees a list from admin_topic_partitions and its handles; NULL is a no-op. */
void admin_topic_partitions_destroy(kafka_List_t *list);

/* A list of strings owned by the caller. */
typedef struct {
    char **items;
    size_t count;
} admin_strings_t;

/* Splits a comma-separated list, dropping empty items. */
admin_strings_t admin_comma_list(const char *text);

/* Frees the strings of admin_comma_list. */
void admin_strings_free(admin_strings_t *strings);

/* Lowercase hexadecimal encoding, freed with free(). */
char *admin_to_hex(const uint8_t *bytes, size_t len);

/* Decodes the output of admin_to_hex into a buffer freed with free(). The
 * usage error does not repeat `text`, which may be a secret such as a
 * delegation token's HMAC. */
int admin_from_hex(const char *text, uint8_t **out, size_t *len);

/* Keeps a string the client returned owned (a `_to_string`) until the
 * example ends, and returns it, so it can be passed straight to printf. */
const char *admin_owned(char *text);

/* Keeps a string of this file's own (an `admin_format`, freed with free())
 * until the example ends, and returns it, as `admin_owned` does for the
 * client's strings. */
const char *admin_kept(char *text);

/* Formats into a buffer freed with free(), as asprintf does. */
char *admin_format(const char *format, ...) __attribute__((format(printf, 1, 2)));

#endif
