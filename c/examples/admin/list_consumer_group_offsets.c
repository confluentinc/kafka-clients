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
 * Lists a group's committed offsets with
 * `kafka_admin_Admin_list_consumer_group_offsets_with_group_specs_options`.
 * Without partitions it lists every partition the group has committed an
 * offset for; with partitions it lists those, reporting the ones without a
 * committed offset. With `--require-stable` the broker waits for pending
 * transactional offsets to be committed or aborted instead of leaving them out.
 *
 *     admin_list_consumer_group_offsets orders-app orders 0 orders 1
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_list_consumer_group_offsets [-X key=value]... [--require-stable] <group> [<topic> <partition>]...";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool require_stable;
    char **positional;
    size_t count;
    if (admin_args_flag(args, "require-stable", &require_stable) != 0 ||
        admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no group given");
    }
    const char *group = positional[0];
    kafka_List_t *partitions;
    if (admin_topic_partitions(positional + 1, count - 1, false, &partitions) != 0) {
        return ADMIN_STOP;
    }

    /* No partitions (NULL) means every partition with a committed offset. */
    kafka_admin_ListConsumerGroupOffsetsSpec_t *spec = kafka_admin_ListConsumerGroupOffsetsSpec_new();
    kafka_admin_ListConsumerGroupOffsetsSpec_set_topic_partitions(spec,
                                                                  kafka_List_size(partitions) == 0 ? NULL : partitions);
    admin_topic_partitions_destroy(partitions);
    kafka_Map_t *specs = kafka_Map_new();
    kafka_Map_put(specs, (void *)group, spec);
    kafka_admin_ListConsumerGroupOffsetsOptions_t *options = kafka_admin_ListConsumerGroupOffsetsOptions_new();
    kafka_admin_ListConsumerGroupOffsetsOptions_set_require_stable(options, require_stable);
    kafka_admin_ListConsumerGroupOffsetsResult_t *result =
        kafka_admin_Admin_list_consumer_group_offsets_with_group_specs_options(admin, specs, options);
    kafka_admin_ListConsumerGroupOffsetsOptions_destroy(options);
    kafka_Map_destroy(specs);
    kafka_admin_ListConsumerGroupOffsetsSpec_destroy(spec);

    kafka_common_Error_t *error = NULL;
    kafka_common_KafkaFuture_t *future =
        kafka_admin_ListConsumerGroupOffsetsResult_partitions_to_offset_and_metadata_with_group_id(result, group, &error);
    /* Ordered by topic, then partition; NULL for no committed offset. */
    const kafka_Map_t *offsets = error == NULL ? kafka_common_KafkaFuture_get(future, NULL, &error) : NULL;
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else {
        printf("Group %s: %d partitions\n", group, kafka_Map_size(offsets));
        for (int32_t i = 0; i < kafka_Map_size(offsets); i++) {
            const char *name = admin_owned(kafka_common_TopicPartition_to_string(kafka_Map_key(offsets, i)));
            const kafka_consumer_OffsetAndMetadata_t *offset = kafka_Map_value(offsets, i);
            if (offset == NULL) {
                printf("  %s: no committed offset\n", name);
                continue;
            }
            int32_t leader_epoch = kafka_consumer_OffsetAndMetadata_leader_epoch(offset);
            char *epoch = leader_epoch == -1 ? admin_format("none") : admin_format("%d", leader_epoch);
            char *metadata = admin_debug_string(kafka_consumer_OffsetAndMetadata_metadata(offset));
            printf("  %s: offset %" PRId64 ", leader epoch %s, metadata %s\n", name,
                   kafka_consumer_OffsetAndMetadata_offset(offset), epoch, metadata);
            free(epoch);
            free(metadata);
        }
    }
    kafka_common_KafkaFuture_destroy(future);
    kafka_admin_ListConsumerGroupOffsetsResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
