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
 * Creates a delegation token with
 * `kafka_admin_Admin_create_delegation_token_with_options` and prints its
 * information and HMAC. The HMAC, in hexadecimal, is what
 * `admin_renew_delegation_token` and `admin_expire_delegation_token` take.
 * It is the token's password, so the output is a credential.
 *
 * Principals are written `<type>:<name>`, for example `User:alice`. Without
 * `--owner` the token belongs to the authenticated caller; without
 * `--max-lifetime-ms` the broker's `delegation.token.max.lifetime.ms` applies.
 *
 * The broker must have delegation tokens enabled
 * (`delegation.token.secret.key`) and the connection must be authenticated
 * with SASL (not with a delegation token) or two-way TLS.
 *
 *     admin_create_delegation_token \
 *         -X security.protocol=SASL_PLAINTEXT -X sasl.mechanism=SCRAM-SHA-256 \
 *         -X 'sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="secret";' \
 *         --renewer=User:bob
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_create_delegation_token [-X key=value]... [--renewer=<type>:<name>]... "
                            "[--owner=<type>:<name>] [--max-lifetime-ms=<ms>]";

/* Parses `<type>:<name>`; the principal is owned by the caller. */
static int principal(const char *text, kafka_common_security_auth_KafkaPrincipal_t **out) {
    const char *colon = strchr(text, ':');
    if (colon == NULL || colon == text || colon[1] == '\0') {
        char *quoted = admin_debug_string(text);
        admin_usage("invalid principal %s, expected <type>:<name>", quoted);
        free(quoted);
        return ADMIN_STOP;
    }
    char *principal_type = admin_format("%.*s", (int)(colon - text), text);
    *out = kafka_common_security_auth_KafkaPrincipal_new(principal_type, colon + 1);
    free(principal_type);
    return 0;
}

static void destroy_principals(kafka_List_t *principals) {
    for (int32_t i = 0; i < kafka_List_size(principals); i++) {
        kafka_common_security_auth_KafkaPrincipal_destroy(kafka_List_get(principals, i));
    }
    kafka_List_destroy(principals);
}

/* The strings of a list joined with ","; freed with free(). */
static char *join(const kafka_List_t *strings) {
    char *text = admin_format("%s", "");
    for (int32_t i = 0; i < kafka_List_size(strings); i++) {
        char *longer = admin_format("%s%s%s", text, i > 0 ? "," : "", (const char *)kafka_List_get(strings, i));
        free(text);
        text = longer;
    }
    return text;
}

/* The principals of every `--renewer=<type>:<name>`, in command-line order. */
static int renewers(admin_args_t *args, kafka_List_t **out) {
    const char **values;
    size_t count;
    if (admin_args_values(args, "renewer", &values, &count) != 0) {
        return ADMIN_STOP;
    }
    kafka_List_t *list = kafka_List_new();
    for (size_t i = 0; i < count; i++) {
        kafka_common_security_auth_KafkaPrincipal_t *renewer;
        if (principal(values[i], &renewer) != 0) {
            destroy_principals(list);
            free(values);
            return ADMIN_STOP;
        }
        kafka_List_add(list, renewer);
    }
    free(values);
    *out = list;
    return 0;
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    kafka_List_t *renewer_list;
    if (renewers(args, &renewer_list) != 0) {
        return ADMIN_STOP;
    }
    const char *owner_text;
    kafka_common_security_auth_KafkaPrincipal_t *owner = NULL;
    const char *max_lifetime_text;
    int64_t max_lifetime_ms = 0;
    char **positional;
    size_t count;
    if (admin_args_value(args, "owner", &owner_text) != 0 ||
        (owner_text != NULL && principal(owner_text, &owner) != 0) ||
        admin_args_value(args, "max-lifetime-ms", &max_lifetime_text) != 0 ||
        (max_lifetime_text != NULL && admin_parse_i64("max lifetime", max_lifetime_text, &max_lifetime_ms) != 0) ||
        admin_args_positional(args, &positional, &count) != 0) {
        destroy_principals(renewer_list);
        kafka_common_security_auth_KafkaPrincipal_destroy(owner);
        return ADMIN_STOP;
    }
    if (count != 0) {
        destroy_principals(renewer_list);
        kafka_common_security_auth_KafkaPrincipal_destroy(owner);
        return admin_usage("unexpected positional argument");
    }

    kafka_admin_CreateDelegationTokenOptions_t *options = kafka_admin_CreateDelegationTokenOptions_new();
    kafka_admin_CreateDelegationTokenOptions_set_renewers(options, renewer_list);
    kafka_admin_CreateDelegationTokenOptions_set_owner(options, owner);
    if (max_lifetime_text != NULL) {
        kafka_admin_CreateDelegationTokenOptions_set_max_lifetime_ms(options, max_lifetime_ms);
    }
    destroy_principals(renewer_list);
    kafka_common_security_auth_KafkaPrincipal_destroy(owner);
    kafka_admin_CreateDelegationTokenResult_t *result =
        kafka_admin_Admin_create_delegation_token_with_options(admin, options);
    kafka_admin_CreateDelegationTokenOptions_destroy(options);
    kafka_common_Error_t *error = NULL;
    const kafka_common_security_token_delegation_DelegationToken_t *token =
        kafka_common_KafkaFuture_get(kafka_admin_CreateDelegationTokenResult_delegation_token(result), NULL, &error);
    if (error != NULL) {
        kafka_admin_CreateDelegationTokenResult_destroy(result);
        return admin_error(error);
    }
    const kafka_common_security_token_delegation_TokenInformation_t *info =
        kafka_common_security_token_delegation_DelegationToken_token_info(token);
    printf("Created delegation token %s\n", kafka_common_security_token_delegation_TokenInformation_token_id(info));
    printf("Owner: %s\n", admin_owned(kafka_common_security_token_delegation_TokenInformation_owner_as_string(info)));
    printf("Requester: %s\n",
           admin_owned(kafka_common_security_token_delegation_TokenInformation_token_requester_as_string(info)));
    kafka_List_t *renewer_names = kafka_common_security_token_delegation_TokenInformation_renewers_as_string(info);
    char *names = join(renewer_names);
    printf("Renewers: %s\n", names);
    free(names);
    kafka_List_destroy(renewer_names);
    printf("Issue timestamp: %" PRId64 "\n", kafka_common_security_token_delegation_TokenInformation_issue_timestamp(info));
    printf("Expiry timestamp: %" PRId64 "\n",
           kafka_common_security_token_delegation_TokenInformation_expiry_timestamp(info));
    printf("Max timestamp: %" PRId64 "\n", kafka_common_security_token_delegation_TokenInformation_max_timestamp(info));
    /* The HMAC is the token's password: with the token id it authenticates as
     * the owner. This is the only time it is shown without asking for it, so
     * keep it as you would a password. */
    printf("HMAC (base64): %s\n",
           admin_owned(kafka_common_security_token_delegation_DelegationToken_hmac_as_base64_string(token)));
    kafka_Bytes_t hmac = kafka_common_security_token_delegation_DelegationToken_hmac(token);
    char *hex = admin_to_hex(hmac.data, (size_t)hmac.len);
    printf("HMAC (hex): %s\n", hex);
    free(hex);
    kafka_admin_CreateDelegationTokenResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
