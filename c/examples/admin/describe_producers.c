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
 * Describes the active idempotent and transactional producers of partitions
 * with `kafka_admin_Admin_describe_producers_with_options`. The partition
 * leader answers unless `--broker` names another replica.
 *
 * A producer with a current transaction start offset has a transaction open on
 * the partition. Its producer id, producer epoch and coordinator epoch are
 * what `admin_abort_transaction` takes to abort a hanging transaction; an
 * absent coordinator epoch or start offset prints as -1.
 *
 *     admin_describe_producers orders 0 orders 1
 */

#include <inttypes.h>
#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_producers [-X key=value]... [--broker=<id>] (<topic> <partition>)...";

static void print_state(const char *partition, const kafka_admin_DescribeProducersResult_PartitionProducerState_t *state) {
    kafka_List_t *producers = kafka_admin_DescribeProducersResult_PartitionProducerState_active_producers(state);
    printf("Partition %s: %d active producers\n", partition, kafka_List_size(producers));
    for (int32_t i = 0; i < kafka_List_size(producers); i++) {
        const kafka_admin_ProducerState_t *producer = kafka_List_get(producers, i);
        /* An absent coordinator epoch or start offset is -1. */
        printf("  producer id %" PRId64 ", producer epoch %d, coordinator epoch %d, last sequence %d, last timestamp "
               "%" PRId64 ", current transaction start offset %" PRId64 "\n",
               kafka_admin_ProducerState_producer_id(producer), kafka_admin_ProducerState_producer_epoch(producer),
               kafka_admin_ProducerState_coordinator_epoch(producer), kafka_admin_ProducerState_last_sequence(producer),
               kafka_admin_ProducerState_last_timestamp(producer),
               kafka_admin_ProducerState_current_transaction_start_offset(producer));
    }
    kafka_List_destroy(producers);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    const char *broker;
    int32_t broker_id = -1;
    char **positional;
    size_t count;
    kafka_List_t *partitions;
    if (admin_args_value(args, "broker", &broker) != 0 ||
        (broker != NULL && admin_parse_i32("broker id", broker, &broker_id) != 0) ||
        admin_args_positional(args, &positional, &count) != 0 ||
        admin_topic_partitions(positional, count, true, &partitions) != 0) {
        return ADMIN_STOP;
    }

    kafka_admin_DescribeProducersOptions_t *options = kafka_admin_DescribeProducersOptions_new();
    if (broker != NULL) {
        kafka_admin_DescribeProducersOptions_set_broker_id(options, broker_id);
    }
    kafka_admin_DescribeProducersResult_t *result =
        kafka_admin_Admin_describe_producers_with_options(admin, partitions, options);
    kafka_admin_DescribeProducersOptions_destroy(options);
    for (int32_t i = 0; i < kafka_List_size(partitions); i++) {
        const kafka_common_TopicPartition_t *partition = kafka_List_get(partitions, i);
        const char *name = admin_owned(kafka_common_TopicPartition_to_string(partition));
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_t *future = kafka_admin_DescribeProducersResult_partition_result(result, partition, &error);
        const kafka_admin_DescribeProducersResult_PartitionProducerState_t *state = NULL;
        if (error == NULL) {
            state = kafka_common_KafkaFuture_get(future, NULL, &error);
        }
        if (error == NULL) {
            print_state(name, state);
        } else {
            admin_fail(error, "Failed to describe producers of %s", name);
            kafka_common_Error_destroy(error);
        }
        kafka_common_KafkaFuture_destroy(future);
    }
    kafka_admin_DescribeProducersResult_destroy(result);
    admin_topic_partitions_destroy(partitions);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
