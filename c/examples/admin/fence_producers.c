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
 * Fences the producers of transactional ids with
 * `kafka_admin_Admin_fence_producers`. The coordinator bumps each id's
 * producer epoch and aborts its open transaction, so a producer still using
 * the id fails with `ProducerFencedError` on its next transactional call. The
 * example prints the producer id and the new epoch.
 *
 *     admin_fence_producers my-transactional-id
 */

#include <inttypes.h>
#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_fence_producers [-X key=value]... <transactional_id>...";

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
    kafka_admin_FenceProducersResult_t *result = kafka_admin_Admin_fence_producers(admin, ids);
    kafka_List_destroy(ids);
    for (size_t i = 0; i < count; i++) {
        const char *transactional_id = transactional_ids[i];
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_t *producer_id_future = NULL;
        kafka_common_KafkaFuture_t *epoch_future = NULL;
        const int64_t *producer_id = NULL;
        const int16_t *epoch = NULL;
        producer_id_future = kafka_admin_FenceProducersResult_producer_id(result, transactional_id, &error);
        if (error == NULL) {
            producer_id = kafka_common_KafkaFuture_get(producer_id_future, NULL, &error);
        }
        if (error == NULL) {
            epoch_future = kafka_admin_FenceProducersResult_epoch_id(result, transactional_id, &error);
        }
        if (error == NULL) {
            epoch = kafka_common_KafkaFuture_get(epoch_future, NULL, &error);
        }
        if (error == NULL) {
            printf("Fenced %s: producer id %" PRId64 ", epoch %d\n", transactional_id, *producer_id, *epoch);
        } else {
            admin_fail(error, "Failed to fence %s", transactional_id);
            kafka_common_Error_destroy(error);
        }
        kafka_common_KafkaFuture_destroy(producer_id_future);
        kafka_common_KafkaFuture_destroy(epoch_future);
    }
    kafka_admin_FenceProducersResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
