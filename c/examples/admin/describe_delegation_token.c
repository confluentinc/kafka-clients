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
 * Describes delegation tokens with
 * `kafka_admin_Admin_describe_delegation_token_with_options`. With owner
 * principals (`<type>:<name>`, for example `User:alice`) only their tokens are
 * returned, otherwise every token the caller may describe: its own, those it
 * renews and those it has `DESCRIBE` permission on.
 *
 * A token's HMAC is its password: with the token id it authenticates as the
 * owner. It is printed only with `--show-hmac`.
 *
 * The broker must have delegation tokens enabled and the connection must be
 * authenticated with SASL (not with a delegation token) or two-way TLS.
 *
 *     admin_describe_delegation_token -X security.protocol=SASL_PLAINTEXT ... User:alice
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_delegation_token [-X key=value]... [--show-hmac] [<type>:<name>]...";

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

static int compare_tokens(const void *left, const void *right) {
    const kafka_common_security_token_delegation_DelegationToken_t *a = *(const void *const *)left;
    const kafka_common_security_token_delegation_DelegationToken_t *b = *(const void *const *)right;
    return strcmp(kafka_common_security_token_delegation_TokenInformation_token_id(
                      kafka_common_security_token_delegation_DelegationToken_token_info(a)),
                  kafka_common_security_token_delegation_TokenInformation_token_id(
                      kafka_common_security_token_delegation_DelegationToken_token_info(b)));
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool show_hmac;
    char **positional;
    size_t count;
    if (admin_args_flag(args, "show-hmac", &show_hmac) != 0 || admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    kafka_List_t *owners = kafka_List_new();
    for (size_t i = 0; i < count; i++) {
        kafka_common_security_auth_KafkaPrincipal_t *owner;
        if (principal(positional[i], &owner) != 0) {
            destroy_principals(owners);
            return ADMIN_STOP;
        }
        kafka_List_add(owners, owner);
    }

    kafka_admin_DescribeDelegationTokenOptions_t *options = kafka_admin_DescribeDelegationTokenOptions_new();
    /* No owner (NULL) means every token. */
    kafka_admin_DescribeDelegationTokenOptions_set_owners(options, count > 0 ? owners : NULL);
    destroy_principals(owners);
    kafka_admin_DescribeDelegationTokenResult_t *result =
        kafka_admin_Admin_describe_delegation_token_with_options(admin, options);
    kafka_admin_DescribeDelegationTokenOptions_destroy(options);
    kafka_common_Error_t *error = NULL;
    const kafka_List_t *tokens =
        kafka_common_KafkaFuture_get(kafka_admin_DescribeDelegationTokenResult_delegation_tokens(result), NULL, &error);
    if (error != NULL) {
        kafka_admin_DescribeDelegationTokenResult_destroy(result);
        return admin_error(error);
    }
    size_t size = (size_t)kafka_List_size(tokens);
    if (size == 0) {
        printf("No delegation tokens\n");
    }
    const kafka_common_security_token_delegation_DelegationToken_t **sorted = malloc((size + 1) * sizeof *sorted);
    if (sorted == NULL) {
        abort();
    }
    for (size_t i = 0; i < size; i++) {
        sorted[i] = kafka_List_get(tokens, (int32_t)i);
    }
    qsort(sorted, size, sizeof *sorted, compare_tokens);
    for (size_t i = 0; i < size; i++) {
        const kafka_common_security_token_delegation_TokenInformation_t *info =
            kafka_common_security_token_delegation_DelegationToken_token_info(sorted[i]);
        char *owner = kafka_common_security_token_delegation_TokenInformation_owner_as_string(info);
        char *requester = kafka_common_security_token_delegation_TokenInformation_token_requester_as_string(info);
        kafka_List_t *renewer_names = kafka_common_security_token_delegation_TokenInformation_renewers_as_string(info);
        char *renewers = join(renewer_names);
        printf("Token %s: owner %s, requester %s, renewers [%s], issued %" PRId64 ", expires %" PRId64
               ", max %" PRId64 "\n",
               kafka_common_security_token_delegation_TokenInformation_token_id(info), owner, requester, renewers,
               kafka_common_security_token_delegation_TokenInformation_issue_timestamp(info),
               kafka_common_security_token_delegation_TokenInformation_expiry_timestamp(info),
               kafka_common_security_token_delegation_TokenInformation_max_timestamp(info));
        free(renewers);
        kafka_List_destroy(renewer_names);
        kafka_string_destroy(owner);
        kafka_string_destroy(requester);
        if (show_hmac) {
            kafka_Bytes_t hmac = kafka_common_security_token_delegation_DelegationToken_hmac(sorted[i]);
            char *hex = admin_to_hex(hmac.data, (size_t)hmac.len);
            printf("  HMAC (hex): %s\n", hex);
            free(hex);
        }
    }
    free(sorted);
    kafka_admin_DescribeDelegationTokenResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
