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
 * Unregisters a KRaft controller with `kafka_admin_Admin_unregister_controller`
 * (KAFKA-20395): the active controller removes the controller's registration,
 * for example after the node has been removed from the controller quorum
 * (KIP-853) and shut down for good. The controller refuses an id that is not
 * registered (`ControllerIdNotRegisteredError`) and the id of the active
 * controller itself (`InvalidRequestError`).
 *
 * A broker forwards the request to the active controller; with
 * `-X bootstrap.controllers=...` the client sends it to the controllers
 * directly.
 *
 *     admin_unregister_controller 3001
 */

#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_unregister_controller [-X key=value]... <controller_id>";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count != 1) {
        return admin_usage("expected exactly one controller id");
    }
    int32_t controller_id;
    if (admin_parse_i32("controller id", positional[0], &controller_id) != 0) {
        return ADMIN_STOP;
    }

    kafka_admin_UnregisterControllerResult_t *result = kafka_admin_Admin_unregister_controller(admin, controller_id);
    kafka_common_KafkaFuture_t *future = kafka_admin_UnregisterControllerResult_all(result);
    kafka_common_Error_t *error = NULL;
    kafka_common_KafkaFuture_get(future, NULL, &error);
    kafka_common_KafkaFuture_destroy(future);
    kafka_admin_UnregisterControllerResult_destroy(result);
    if (error != NULL) {
        return admin_error(error);
    }
    printf("Controller %d unregistered\n", controller_id);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
