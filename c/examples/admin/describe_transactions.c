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
 * Describes transactional ids with `kafka_admin_Admin_describe_transactions`:
 * each id's coordinator, state, producer id and epoch, timeout, and the
 * partitions of its current transaction. Each id is asked of its own
 * transaction coordinator; an id the coordinator does not know fails with
 * `TransactionalIdNotFoundError`.
 *
 *     admin_describe_transactions my-transactional-id
 */

#include <inttypes.h>
#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_transactions [-X key=value]... <transactional_id>...";

static void print_description(const char *transactional_id, const kafka_admin_TransactionDescription_t *description) {
    /* -1 is Java's empty `OptionalLong`. */
    int64_t start_time = kafka_admin_TransactionDescription_transaction_start_time_ms(description);
    char start[32] = "none";
    if (start_time != -1) {
        snprintf(start, sizeof start, "%" PRId64, start_time);
    }
    printf("Transaction %s: state %s, coordinator %d, producer id %" PRId64 ", producer epoch %d, timeout %" PRId64
           " ms, start time %s\n",
           transactional_id,
           admin_owned(kafka_admin_TransactionState_to_string(kafka_admin_TransactionDescription_state(description))),
           kafka_admin_TransactionDescription_coordinator_id(description),
           kafka_admin_TransactionDescription_producer_id(description),
           kafka_admin_TransactionDescription_producer_epoch(description),
           kafka_admin_TransactionDescription_transaction_timeout_ms(description), start);
    /* Already ordered by topic, then partition. */
    kafka_List_t *partitions = kafka_admin_TransactionDescription_topic_partitions(description);
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        printf("  partition %s\n", admin_owned(kafka_common_TopicPartition_to_string(kafka_List_get(partitions, i))));
    }
    kafka_List_destroy(partitions);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **transactional_ids;
    size_t count;
    if (admin_args_positional(args, &transactional_ids, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no transactional id given");
    }

    kafka_List_t *ids = kafka_List_new();
    for (size_t i = 0; i < count; i++) {
        kafka_List_add(ids, transactional_ids[i]);
    }
    kafka_admin_DescribeTransactionsResult_t *result = kafka_admin_Admin_describe_transactions(admin, ids);
    kafka_List_destroy(ids);
    for (size_t i = 0; i < count; i++) {
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_t *future =
            kafka_admin_DescribeTransactionsResult_description(result, transactional_ids[i], &error);
        const kafka_admin_TransactionDescription_t *description = NULL;
        if (error == NULL) {
            description = kafka_common_KafkaFuture_get(future, NULL, &error);
        }
        if (error == NULL) {
            print_description(transactional_ids[i], description);
        } else {
            admin_fail(error, "Failed to describe transaction %s", transactional_ids[i]);
            kafka_common_Error_destroy(error);
        }
        kafka_common_KafkaFuture_destroy(future);
    }
    kafka_admin_DescribeTransactionsResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
