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
 * Looks up partition offsets with `kafka_admin_Admin_list_offsets_with_options`.
 * Each partition is given as topic and partition followed by what to look up:
 * `earliest`, `latest`, `max_timestamp` (the record with the highest
 * timestamp), `earliest_local` and `latest_tiered` (tiered storage),
 * `earliest_pending_upload`, or `timestamp:<ms>` (the first record at or
 * after that time). With `read_committed` the latest offset stops at the last
 * stable offset, before any open transaction.
 *
 *     admin_list_offsets read_uncommitted orders 0 earliest orders 0 timestamp:1700000000000
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] =
    "usage: admin_list_offsets [-X key=value]... <read_committed|read_uncommitted> "
    "<topic> <partition> <earliest|latest|max_timestamp|earliest_local|latest_tiered|earliest_pending_upload|timestamp:ms>...";

/* A partition to look up and its spec; `owned_spec` is set for a
 * `timestamp:` spec, which is not a singleton. */
typedef struct {
    kafka_common_TopicPartition_t *partition;
    const kafka_admin_OffsetSpec_t *spec;
    kafka_admin_OffsetSpec_t *owned_spec;
} lookup_t;

static int offset_spec(const char *text, lookup_t *lookup) {
    if (strncmp(text, "timestamp:", 10) == 0) {
        int64_t timestamp;
        if (admin_parse_i64("timestamp", text + 10, &timestamp) != 0) {
            return ADMIN_STOP;
        }
        lookup->owned_spec = kafka_admin_OffsetSpec_for_timestamp(timestamp);
        lookup->spec = lookup->owned_spec;
        return 0;
    }
    static const char *const names[] = {"earliest",       "latest",        "max_timestamp",
                                        "earliest_local", "latest_tiered", "earliest_pending_upload"};
    size_t index;
    if (admin_choose("offset spec", text, names, 6, &index) != 0) {
        return ADMIN_STOP;
    }
    const kafka_admin_OffsetSpec_t *specs[] = {
        kafka_admin_OffsetSpec_earliest(),       kafka_admin_OffsetSpec_latest(),
        kafka_admin_OffsetSpec_max_timestamp(),  kafka_admin_OffsetSpec_earliest_local(),
        kafka_admin_OffsetSpec_latest_tiered(), kafka_admin_OffsetSpec_earliest_pending_upload(),
    };
    lookup->spec = specs[index];
    return 0;
}

static void lookups_free(lookup_t *lookups, size_t count) {
    for (size_t i = 0; i < count; i++) {
        kafka_common_TopicPartition_destroy(lookups[i].partition);
        kafka_admin_OffsetSpec_destroy(lookups[i].owned_spec);
    }
    free(lookups);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count == 0) {
        return admin_usage("no isolation level given");
    }
    static const char *const levels[] = {"read_committed", "read_uncommitted"};
    size_t level;
    if (admin_choose("isolation level", positional[0], levels, 2, &level) != 0 ||
        admin_groups(count - 1, 3, true) != 0) {
        return ADMIN_STOP;
    }
    const kafka_common_IsolationLevel_t *isolation_level =
        level == 0 ? kafka_common_IsolationLevel_read_committed() : kafka_common_IsolationLevel_read_uncommitted();

    char **specs = positional + 1;
    size_t groups = (count - 1) / 3;
    lookup_t *lookups = calloc(groups, sizeof *lookups);
    size_t lookup_count = 0;
    for (size_t i = 0; i < groups; i++) {
        lookup_t lookup = {NULL, NULL, NULL};
        if (admin_topic_partition(&specs[3 * i], &lookup.partition) != 0) {
            lookups_free(lookups, lookup_count);
            return ADMIN_STOP;
        }
        if (offset_spec(specs[3 * i + 2], &lookup) != 0) {
            kafka_common_TopicPartition_destroy(lookup.partition);
            lookups_free(lookups, lookup_count);
            return ADMIN_STOP;
        }
        /* One lookup per partition: a later spec for the same partition wins. */
        bool replaced = false;
        for (size_t j = 0; j < lookup_count && !replaced; j++) {
            if (admin_same_partition(lookups[j].partition, lookup.partition)) {
                kafka_common_TopicPartition_destroy(lookup.partition);
                kafka_admin_OffsetSpec_destroy(lookups[j].owned_spec);
                lookups[j].spec = lookup.spec;
                lookups[j].owned_spec = lookup.owned_spec;
                replaced = true;
            }
        }
        if (!replaced) {
            lookups[lookup_count++] = lookup;
        }
    }

    kafka_Map_t *offset_specs = kafka_Map_new();
    for (size_t i = 0; i < lookup_count; i++) {
        kafka_Map_put(offset_specs, lookups[i].partition, (void *)lookups[i].spec);
    }
    kafka_admin_ListOffsetsOptions_t *options = kafka_admin_ListOffsetsOptions_with_isolation_level(isolation_level);
    kafka_admin_ListOffsetsResult_t *result = kafka_admin_Admin_list_offsets_with_options(admin, offset_specs, options);
    kafka_admin_ListOffsetsOptions_destroy(options);
    kafka_Map_destroy(offset_specs);
    int status = 0;
    for (size_t i = 0; i < lookup_count && status == 0; i++) {
        const char *name = admin_owned(kafka_common_TopicPartition_to_string(lookups[i].partition));
        kafka_common_Error_t *error = NULL;
        kafka_common_KafkaFuture_t *future =
            kafka_admin_ListOffsetsResult_partition_result(result, lookups[i].partition, &error);
        if (error != NULL) {
            status = admin_error(error);
            break;
        }
        const kafka_admin_ListOffsetsResult_ListOffsetsResultInfo_t *info = kafka_common_KafkaFuture_get(future, NULL, &error);
        if (error == NULL) {
            int32_t epoch = kafka_admin_ListOffsetsResult_ListOffsetsResultInfo_leader_epoch(info);
            char epoch_text[16] = "none";
            if (epoch >= 0) {
                snprintf(epoch_text, sizeof epoch_text, "%d", epoch);
            }
            printf("%s: offset %" PRId64 ", timestamp %" PRId64 ", leader epoch %s\n", name,
                   kafka_admin_ListOffsetsResult_ListOffsetsResultInfo_offset(info),
                   kafka_admin_ListOffsetsResult_ListOffsetsResultInfo_timestamp(info), epoch_text);
        } else {
            admin_fail(error, "Failed to list offsets of %s", name);
            kafka_common_Error_destroy(error);
        }
        kafka_common_KafkaFuture_destroy(future);
    }
    kafka_admin_ListOffsetsResult_destroy(result);
    lookups_free(lookups, lookup_count);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
