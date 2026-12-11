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
 * Lists the transactions the transaction coordinators know about with
 * `kafka_admin_Admin_list_transactions_with_options`. Every broker is asked,
 * so on a large cluster filter the result: by state (`--states`, Java's state
 * names such as `Ongoing` or `PrepareCommit`, in any case), by producer id, by
 * transactional id regular expression, or with `--duration-ms` to keep only
 * transactions running for longer than that.
 *
 *     admin_list_transactions --states=Ongoing --duration-ms=60000
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_list_transactions [-X key=value]... [--states=<state>,...] "
                            "[--producer-ids=<id>,...] [--duration-ms=<ms>] [--pattern=<regex>]";

static const char *const STATE_NAMES[] = {
    "ongoing", "prepareabort", "preparecommit", "completeabort", "completecommit", "empty", "prepareepochfence",
};

static const kafka_admin_TransactionState_t *state_at(size_t index) {
    switch (index) {
    case 0:
        return kafka_admin_TransactionState_ongoing();
    case 1:
        return kafka_admin_TransactionState_prepare_abort();
    case 2:
        return kafka_admin_TransactionState_prepare_commit();
    case 3:
        return kafka_admin_TransactionState_complete_abort();
    case 4:
        return kafka_admin_TransactionState_complete_commit();
    case 5:
        return kafka_admin_TransactionState_empty();
    default:
        return kafka_admin_TransactionState_prepare_epoch_fence();
    }
}

/* Sets the state filter from a comma-separated list of state names. */
static int filter_states(kafka_admin_ListTransactionsOptions_t *options, const char *text) {
    admin_strings_t names = admin_comma_list(text);
    kafka_List_t *states = kafka_List_new();
    int status = 0;
    for (size_t i = 0; i < names.count && status == 0; i++) {
        size_t index;
        status = admin_choose("state", names.items[i], STATE_NAMES, sizeof STATE_NAMES / sizeof *STATE_NAMES, &index);
        if (status == 0) {
            kafka_List_add(states, (void *)state_at(index));
        }
    }
    if (status == 0) {
        kafka_admin_ListTransactionsOptions_filter_states(options, states);
    }
    kafka_List_destroy(states);
    admin_strings_free(&names);
    return status;
}

/* Sets the producer id filter from a comma-separated list of ids. */
static int filter_producer_ids(kafka_admin_ListTransactionsOptions_t *options, const char *text) {
    admin_strings_t ids = admin_comma_list(text);
    int64_t *values = calloc(ids.count + 1, sizeof *values);
    kafka_List_t *list = kafka_List_new();
    int status = 0;
    for (size_t i = 0; i < ids.count && status == 0; i++) {
        status = admin_parse_i64("producer id", ids.items[i], &values[i]);
        if (status == 0) {
            kafka_List_add(list, &values[i]);
        }
    }
    if (status == 0) {
        kafka_admin_ListTransactionsOptions_filter_producer_ids(options, list);
    }
    kafka_List_destroy(list);
    free(values);
    admin_strings_free(&ids);
    return status;
}

static int compare_listings(const void *left, const void *right) {
    return strcmp(kafka_admin_TransactionListing_transactional_id(*(const kafka_admin_TransactionListing_t *const *)left),
                  kafka_admin_TransactionListing_transactional_id(*(const kafka_admin_TransactionListing_t *const *)right));
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    const char *states;
    const char *producer_ids;
    const char *duration_text;
    const char *pattern;
    int64_t duration_ms = 0;
    char **positional;
    size_t count;
    if (admin_args_value(args, "states", &states) != 0 || admin_args_value(args, "producer-ids", &producer_ids) != 0 ||
        admin_args_value(args, "duration-ms", &duration_text) != 0 ||
        (duration_text != NULL && admin_parse_i64("duration", duration_text, &duration_ms) != 0) ||
        admin_args_value(args, "pattern", &pattern) != 0 || admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count != 0) {
        return admin_usage("unexpected positional argument");
    }

    kafka_admin_ListTransactionsOptions_t *options = kafka_admin_ListTransactionsOptions_new();
    if ((states != NULL && filter_states(options, states) != 0) ||
        (producer_ids != NULL && filter_producer_ids(options, producer_ids) != 0)) {
        kafka_admin_ListTransactionsOptions_destroy(options);
        return ADMIN_STOP;
    }
    if (duration_text != NULL) {
        kafka_admin_ListTransactionsOptions_filter_on_duration(options, duration_ms);
    }
    if (pattern != NULL) {
        kafka_admin_ListTransactionsOptions_filter_on_transactional_id_pattern(options, pattern);
    }

    kafka_admin_ListTransactionsResult_t *result = kafka_admin_Admin_list_transactions_with_options(admin, options);
    kafka_admin_ListTransactionsOptions_destroy(options);
    kafka_common_KafkaFuture_t *all = kafka_admin_ListTransactionsResult_all(result);
    kafka_common_Error_t *error = NULL;
    const kafka_List_t *listings = kafka_common_KafkaFuture_get(all, NULL, &error);
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else {
        int32_t size = kafka_List_size(listings);
        if (size == 0) {
            printf("No transactions\n");
        }
        const kafka_admin_TransactionListing_t **sorted = calloc((size_t)size + 1, sizeof *sorted);
        for (int32_t i = 0; i < size; i++) {
            sorted[i] = kafka_List_get(listings, i);
        }
        qsort(sorted, (size_t)size, sizeof *sorted, compare_listings);
        for (int32_t i = 0; i < size; i++) {
            printf("Transaction %s: producer id %" PRId64 ", state %s\n",
                   kafka_admin_TransactionListing_transactional_id(sorted[i]),
                   kafka_admin_TransactionListing_producer_id(sorted[i]),
                   admin_owned(kafka_admin_TransactionState_to_string(kafka_admin_TransactionListing_state(sorted[i]))));
        }
        free(sorted);
    }
    kafka_common_KafkaFuture_destroy(all);
    kafka_admin_ListTransactionsResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
