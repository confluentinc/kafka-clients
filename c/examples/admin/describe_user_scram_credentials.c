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
 * Describes SASL/SCRAM credentials with
 * `kafka_admin_Admin_describe_user_scram_credentials_with_users`: the
 * mechanisms and iteration counts of each user's credentials, never the
 * salted passwords.
 *
 * Without users every user with a credential is described. A given user
 * without one fails with a resource-not-found error.
 *
 *     admin_describe_user_scram_credentials alice bob
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_user_scram_credentials [-X key=value]... [<user>...]";

static int compare_texts(const void *left, const void *right) {
    return strcmp(*(char *const *)left, *(char *const *)right);
}

static void print_description(const kafka_admin_UserScramCredentialsDescription_t *description) {
    kafka_List_t *infos = kafka_admin_UserScramCredentialsDescription_credential_infos(description);
    size_t count = (size_t)kafka_List_size(infos);
    char **credentials = malloc((count + 1) * sizeof *credentials);
    if (credentials == NULL) {
        abort();
    }
    for (size_t i = 0; i < count; i++) {
        const kafka_admin_ScramCredentialInfo_t *info = kafka_List_get(infos, (int32_t)i);
        credentials[i] = admin_format(
            "%s iterations=%d", kafka_admin_ScramMechanism_mechanism_name(kafka_admin_ScramCredentialInfo_mechanism(info)),
            kafka_admin_ScramCredentialInfo_iterations(info));
    }
    kafka_List_destroy(infos);
    qsort(credentials, count, sizeof *credentials, compare_texts);
    printf("User %s: ", kafka_admin_UserScramCredentialsDescription_name(description));
    for (size_t i = 0; i < count; i++) {
        printf("%s%s", i > 0 ? ", " : "", credentials[i]);
        free(credentials[i]);
    }
    printf("\n");
    free(credentials);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **users;
    size_t count;
    if (admin_args_positional(args, &users, &count) != 0) {
        return ADMIN_STOP;
    }

    kafka_common_Error_t *error = NULL;
    if (count == 0) {
        kafka_admin_DescribeUserScramCredentialsResult_t *result =
            kafka_admin_Admin_describe_user_scram_credentials(admin);
        kafka_common_KafkaFuture_t *all = kafka_admin_DescribeUserScramCredentialsResult_all(result);
        /* The map is sorted by user name. */
        const kafka_Map_t *descriptions = kafka_common_KafkaFuture_get(all, NULL, &error);
        if (error == NULL) {
            for (int32_t i = 0; i < kafka_Map_size(descriptions); i++) {
                print_description(kafka_Map_value(descriptions, i));
            }
        }
        kafka_common_KafkaFuture_destroy(all);
        kafka_admin_DescribeUserScramCredentialsResult_destroy(result);
        return error != NULL ? admin_error(error) : 0;
    }
    /* One request for all users; each user's description is its own future. */
    kafka_List_t *user_list = kafka_List_new();
    for (size_t i = 0; i < count; i++) {
        kafka_List_add(user_list, users[i]);
    }
    kafka_admin_DescribeUserScramCredentialsResult_t *result =
        kafka_admin_Admin_describe_user_scram_credentials_with_users(admin, user_list);
    kafka_List_destroy(user_list);
    for (size_t i = 0; i < count; i++) {
        kafka_common_KafkaFuture_t *future = kafka_admin_DescribeUserScramCredentialsResult_description(result, users[i]);
        const kafka_admin_UserScramCredentialsDescription_t *description = kafka_common_KafkaFuture_get(future, NULL, &error);
        if (error == NULL) {
            print_description(description);
        } else {
            admin_fail(error, "Failed to describe SCRAM credentials of user %s", users[i]);
            kafka_common_Error_destroy(error);
            error = NULL;
        }
        kafka_common_KafkaFuture_destroy(future);
    }
    kafka_admin_DescribeUserScramCredentialsResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
