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
 * Deletes topics by name with `kafka_admin_Admin_delete_topics_with_string_slice`.
 * A topic's future completes once the controller has deleted it; brokers may
 * still report it for a short while after.
 *
 *     admin_delete_topics orders payments
 */

#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_delete_topics [-X key=value]... <topic>...";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **topics;
    size_t count;
    if (admin_args_positional(args, &topics, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no topic given");
    }

    kafka_List_t *names = kafka_List_new();
    for (size_t i = 0; i < count; i++) {
        kafka_List_add(names, topics[i]);
    }
    kafka_admin_DeleteTopicsResult_t *result = kafka_admin_Admin_delete_topics_with_string_slice(admin, names);
    kafka_List_destroy(names);
    /* A by-name call keys its futures by topic name. */
    kafka_Map_t *futures = kafka_admin_DeleteTopicsResult_topic_name_values(result);
    if (futures != NULL) {
        for (size_t i = 0; i < count; i++) {
            kafka_common_Error_t *error = NULL;
            kafka_common_KafkaFuture_get(kafka_Map_get(futures, topics[i]), NULL, &error);
            if (error == NULL) {
                printf("Topic %s deleted\n", topics[i]);
            } else {
                admin_fail(error, "Failed to delete topic %s", topics[i]);
                kafka_common_Error_destroy(error);
            }
        }
        kafka_Map_destroy(futures);
    }
    kafka_admin_DeleteTopicsResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
