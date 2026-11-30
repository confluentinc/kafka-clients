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
 * Force-terminates the transaction of a transactional id with
 * `kafka_admin_Admin_force_terminate_transaction` (KIP-939). Like
 * `admin_fence_producers` it bumps the producer epoch and aborts any ongoing
 * transaction, but it targets one id and also aborts a prepared
 * two-phase-commit transaction, which a producer with
 * `transaction.two.phase.commit.enable` leaves open on purpose until its
 * external coordinator decides.
 *
 *     admin_force_terminate_transaction my-transactional-id
 */

#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_force_terminate_transaction [-X key=value]... <transactional_id>";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count != 1) {
        return admin_usage("expected exactly one transactional id");
    }

    kafka_admin_TerminateTransactionResult_t *result = kafka_admin_Admin_force_terminate_transaction(admin, positional[0]);
    kafka_common_KafkaFuture_t *future = kafka_admin_TerminateTransactionResult_result(result);
    kafka_common_Error_t *error = NULL;
    kafka_common_KafkaFuture_get(future, NULL, &error);
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else {
        printf("Transaction %s terminated\n", positional[0]);
    }
    kafka_common_KafkaFuture_destroy(future);
    kafka_admin_TerminateTransactionResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
