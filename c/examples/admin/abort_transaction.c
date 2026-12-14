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
 * Aborts a hanging transaction on one partition with
 * `kafka_admin_Admin_abort_transaction`. The partition leader writes an abort
 * marker for the producer, so consumers reading committed records can move
 * past the transaction and the last stable offset advances. It is a recovery
 * tool for a transaction its coordinator no longer tracks, and needs
 * `CLUSTER_ACTION` permission.
 *
 * Take the producer id, producer epoch and coordinator epoch from the
 * partition's producer with a current transaction start offset in
 * `admin_describe_producers`; a negative coordinator epoch is sent as 0, as
 * Kafka's `kafka-transactions.sh` does.
 *
 *     admin_abort_transaction orders 0 4001 0 5
 */

#include <inttypes.h>
#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_abort_transaction [-X key=value]... <topic> <partition> <producer_id> "
                            "<producer_epoch> <coordinator_epoch>";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count != 5) {
        return admin_usage("expected a topic, a partition, a producer id, a producer epoch and a coordinator epoch");
    }
    kafka_common_TopicPartition_t *partition;
    if (admin_topic_partition(positional, &partition) != 0) {
        return ADMIN_STOP;
    }
    int64_t producer_id;
    int16_t producer_epoch;
    int32_t coordinator_epoch;
    if (admin_parse_i64("producer id", positional[2], &producer_id) != 0 ||
        admin_parse_i16("producer epoch", positional[3], &producer_epoch) != 0 ||
        admin_parse_i32("coordinator epoch", positional[4], &coordinator_epoch) != 0) {
        kafka_common_TopicPartition_destroy(partition);
        return ADMIN_STOP;
    }

    kafka_admin_AbortTransactionSpec_t *spec = kafka_admin_AbortTransactionSpec_new(
        partition, producer_id, producer_epoch, coordinator_epoch > 0 ? coordinator_epoch : 0);
    kafka_admin_AbortTransactionResult_t *result = kafka_admin_Admin_abort_transaction(admin, spec);
    kafka_admin_AbortTransactionSpec_destroy(spec);
    kafka_common_KafkaFuture_t *all = kafka_admin_AbortTransactionResult_all(result);
    kafka_common_Error_t *error = NULL;
    kafka_common_KafkaFuture_get(all, NULL, &error);
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else {
        printf("Aborted transaction of producer id %" PRId64 ", producer epoch %d on %s\n", producer_id, producer_epoch,
               admin_owned(kafka_common_TopicPartition_to_string(partition)));
    }
    kafka_common_KafkaFuture_destroy(all);
    kafka_admin_AbortTransactionResult_destroy(result);
    kafka_common_TopicPartition_destroy(partition);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
