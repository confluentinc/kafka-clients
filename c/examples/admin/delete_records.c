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
 * Deletes the records of partitions up to an offset with
 * `kafka_admin_Admin_delete_records`. Every record before the given offset is
 * removed and the partition's low watermark moves to it; offset `-1` deletes
 * up to the high watermark, that is every record currently in the partition.
 *
 *     admin_delete_records orders 0 100 orders 1 -1
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_delete_records [-X key=value]... <topic> <partition> <offset>...";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 3, true) != 0) {
        return ADMIN_STOP;
    }
    size_t groups = count / 3;
    kafka_common_TopicPartition_t **partitions = calloc(groups, sizeof *partitions);
    /* One request per partition: a later offset for the same partition wins. */
    kafka_admin_RecordsToDelete_t **requests = calloc(groups, sizeof *requests);
    int status = 0;
    size_t parsed = 0;
    for (; parsed < groups; parsed++) {
        int64_t offset;
        if (admin_topic_partition(&positional[3 * parsed], &partitions[parsed]) != 0) {
            status = ADMIN_STOP;
            break;
        }
        if (admin_parse_i64("offset", positional[3 * parsed + 2], &offset) != 0) {
            parsed++;
            status = ADMIN_STOP;
            break;
        }
        for (size_t j = 0; j < parsed; j++) {
            if (requests[j] != NULL && admin_same_partition(partitions[j], partitions[parsed])) {
                kafka_admin_RecordsToDelete_destroy(requests[j]);
                requests[j] = NULL;
            }
        }
        requests[parsed] = kafka_admin_RecordsToDelete_with_offset(offset);
    }

    if (status == 0) {
        kafka_Map_t *records_to_delete = kafka_Map_new();
        for (size_t i = 0; i < groups; i++) {
            if (requests[i] != NULL) {
                kafka_Map_put(records_to_delete, partitions[i], requests[i]);
            }
        }
        kafka_admin_DeleteRecordsResult_t *result = kafka_admin_Admin_delete_records(admin, records_to_delete);
        kafka_Map_destroy(records_to_delete);
        kafka_Map_t *low_watermarks = kafka_admin_DeleteRecordsResult_low_watermarks(result);
        for (size_t i = 0; i < groups; i++) {
            const char *name = admin_owned(kafka_common_TopicPartition_to_string(partitions[i]));
            kafka_common_Error_t *error = NULL;
            const kafka_admin_DeletedRecords_t *deleted =
                kafka_common_KafkaFuture_get(kafka_Map_get(low_watermarks, partitions[i]), NULL, &error);
            if (error == NULL) {
                printf("Deleted records of partition %s: low watermark %" PRId64 "\n", name,
                       kafka_admin_DeletedRecords_low_watermark(deleted));
            } else {
                admin_fail(error, "Failed to delete records of partition %s", name);
                kafka_common_Error_destroy(error);
            }
        }
        kafka_Map_destroy(low_watermarks);
        kafka_admin_DeleteRecordsResult_destroy(result);
    }
    for (size_t i = 0; i < parsed; i++) {
        kafka_common_TopicPartition_destroy(partitions[i]);
        kafka_admin_RecordsToDelete_destroy(requests[i]);
    }
    free(partitions);
    free(requests);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
