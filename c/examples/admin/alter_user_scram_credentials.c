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
 * Creates, updates and deletes SASL/SCRAM credentials with
 * `kafka_admin_Admin_alter_user_scram_credentials`.
 *
 * The arguments are a sequence of alterations:
 * `UPSERT <user> <mechanism> <iterations> <password> [<salt>]` sets a
 * credential, salting the password with a random salt unless one is given,
 * and `DELETE <user> <mechanism>` removes one. The mechanism is
 * `SCRAM-SHA-256` or `SCRAM-SHA-512`. A KRaft controller accepts only one
 * alteration per user in a request: a user with several fails with a
 * duplicate-resource error. The broker needs no SCRAM listener to store
 * credentials, only a KRaft metadata version that supports them.
 *
 *     admin_alter_user_scram_credentials \
 *         UPSERT alice SCRAM-SHA-256 8192 secret DELETE bob SCRAM-SHA-512
 *
 * A password that starts with `--` would be read as an option: put a bare
 * `--` before the alterations, which ends the options.
 *
 *     admin_alter_user_scram_credentials -- UPSERT alice SCRAM-SHA-256 8192 --secret
 */

#include <ctype.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_alter_user_scram_credentials [-X key=value]... "
                            "(UPSERT <user> <mechanism> <iterations> <password> [<salt>] | DELETE <user> <mechanism>)...";

/* The errors below never repeat an argument: with an argument missing, the one
 * in its place may be a password. */

static int mechanism(const char *text, const kafka_admin_ScramMechanism_t **out) {
    char *name = admin_format("%s", text);
    for (char *at = name; *at != '\0'; at++) {
        *at = (char)toupper((unsigned char)*at);
    }
    *out = kafka_admin_ScramMechanism_from_mechanism_name(name);
    free(name);
    if (*out == kafka_admin_ScramMechanism_unknown()) {
        return admin_usage("invalid mechanism, expected SCRAM-SHA-256 or SCRAM-SHA-512");
    }
    return 0;
}

/* An `i32` as Rust's `FromStr` reads it: an optional sign, then only ASCII digits. */
static int iterations(const char *text, int32_t *out) {
    const char *digits = text + (*text == '+' || *text == '-' ? 1 : 0);
    bool valid = *digits != '\0';
    long long value = 0;
    for (const char *at = digits; valid && *at != '\0'; at++) {
        valid = *at >= '0' && *at <= '9';
        value = value * 10 + (*at - '0');
        valid = valid && value <= (long long)INT_MAX + 1;
    }
    if (*text == '-') {
        value = -value;
    }
    if (!valid || value > INT_MAX || value < INT_MIN) {
        return admin_usage("invalid iterations, expected a number");
    }
    *out = (int32_t)value;
    return 0;
}

/* Takes the next `count` arguments of the alteration `keyword`. */
static int take(size_t *at, size_t total, const char *keyword, size_t count) {
    if (total - *at < count) {
        return admin_usage("%s needs %zu arguments", keyword, count);
    }
    *at += count;
    return 0;
}

static void destroy_alterations(kafka_List_t *alterations) {
    for (int32_t i = 0; i < kafka_List_size(alterations); i++) {
        kafka_admin_UserScramCredentialAlteration_destroy(kafka_List_get(alterations, i));
    }
    kafka_List_destroy(alterations);
}

static int alterations(char **args, size_t count, kafka_List_t **out) {
    kafka_List_t *list = kafka_List_new();
    size_t at = 0;
    while (at < count) {
        const char *keyword = args[at++];
        size_t start = at;
        const kafka_admin_ScramMechanism_t *scram_mechanism;
        if (strcmp(keyword, "UPSERT") == 0) {
            int32_t count_iterations;
            if (take(&at, count, "UPSERT", 4) != 0 || mechanism(args[start + 1], &scram_mechanism) != 0 ||
                iterations(args[start + 2], &count_iterations) != 0) {
                destroy_alterations(list);
                return ADMIN_STOP;
            }
            kafka_admin_ScramCredentialInfo_t *info =
                kafka_admin_ScramCredentialInfo_new(scram_mechanism, count_iterations);
            /* The salt is optional: the next argument is one unless it starts
             * another alteration. */
            const char *salt = NULL;
            if (at < count && strcmp(args[at], "UPSERT") != 0 && strcmp(args[at], "DELETE") != 0) {
                salt = args[at++];
            }
            const char *password = args[start + 3];
            kafka_admin_UserScramCredentialUpsertion_t *upsertion;
            if (salt != NULL) {
                kafka_Bytes_t password_bytes = {(const uint8_t *)password, (int32_t)strlen(password)};
                kafka_Bytes_t salt_bytes = {(const uint8_t *)salt, (int32_t)strlen(salt)};
                upsertion =
                    kafka_admin_UserScramCredentialUpsertion_with_salt(args[start], info, password_bytes, salt_bytes);
            } else {
                upsertion = kafka_admin_UserScramCredentialUpsertion_with_str(args[start], info, password);
            }
            kafka_admin_ScramCredentialInfo_destroy(info);
            kafka_List_add(list, kafka_admin_UserScramCredentialAlteration_upsertion(upsertion));
            kafka_admin_UserScramCredentialUpsertion_destroy(upsertion);
        } else if (strcmp(keyword, "DELETE") == 0) {
            if (take(&at, count, "DELETE", 2) != 0 || mechanism(args[start + 1], &scram_mechanism) != 0) {
                destroy_alterations(list);
                return ADMIN_STOP;
            }
            kafka_admin_UserScramCredentialDeletion_t *deletion =
                kafka_admin_UserScramCredentialDeletion_new(args[start], scram_mechanism);
            kafka_List_add(list, kafka_admin_UserScramCredentialAlteration_deletion(deletion));
            kafka_admin_UserScramCredentialDeletion_destroy(deletion);
        } else {
            destroy_alterations(list);
            return admin_usage("expected UPSERT or DELETE");
        }
    }
    if (kafka_List_size(list) == 0) {
        kafka_List_destroy(list);
        return admin_usage("no alteration given");
    }
    *out = list;
    return 0;
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    kafka_List_t *list;
    if (admin_args_positional(args, &positional, &count) != 0 || alterations(positional, count, &list) != 0) {
        return ADMIN_STOP;
    }

    /* The result has one future per user, covering all of that user's alterations. */
    int32_t size = kafka_List_size(list);
    const char **users = malloc(((size_t)size + 1) * sizeof *users);
    if (users == NULL) {
        abort();
    }
    size_t user_count = 0;
    for (int32_t i = 0; i < size; i++) {
        const char *user = kafka_admin_UserScramCredentialAlteration_user(kafka_List_get(list, i));
        bool seen = false;
        for (size_t j = 0; j < user_count && !seen; j++) {
            seen = strcmp(users[j], user) == 0;
        }
        if (!seen) {
            users[user_count++] = user;
        }
    }
    kafka_admin_AlterUserScramCredentialsResult_t *result = kafka_admin_Admin_alter_user_scram_credentials(admin, list);
    kafka_Map_t *values = kafka_admin_AlterUserScramCredentialsResult_values(result);
    for (size_t i = 0; i < user_count; i++) {
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_get(kafka_Map_get(values, (void *)users[i]), NULL, &error);
        if (error == NULL) {
            printf("Altered SCRAM credentials of user %s\n", users[i]);
        } else {
            admin_fail(error, "Failed to alter SCRAM credentials of user %s", users[i]);
            kafka_common_Error_destroy(error);
        }
    }
    kafka_Map_destroy(values);
    kafka_admin_AlterUserScramCredentialsResult_destroy(result);
    free(users);
    destroy_alterations(list);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
