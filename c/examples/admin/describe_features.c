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
 * Describes the cluster's features with `kafka_admin_Admin_describe_features_with_options`:
 * the finalized version levels, which the cluster currently runs, and the
 * version ranges the answering node supports. With `--node-id` that node
 * answers, otherwise any broker does.
 *
 *     admin_describe_features
 */

#include <inttypes.h>
#include <stdio.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_features [-X key=value]... [--node-id=<id>]";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    const char *node_id_text;
    if (admin_args_value(args, "node-id", &node_id_text) != 0) {
        return ADMIN_STOP;
    }
    int32_t node_id = 0;
    if (node_id_text != NULL && admin_parse_i32("node id", node_id_text, &node_id) != 0) {
        return ADMIN_STOP;
    }
    char **positional;
    size_t count;
    if (admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count != 0) {
        return admin_usage("unexpected positional argument");
    }

    kafka_admin_DescribeFeaturesOptions_t *options = kafka_admin_DescribeFeaturesOptions_new();
    if (node_id_text != NULL) {
        kafka_admin_DescribeFeaturesOptions_set_node_id(options, node_id);
    }
    kafka_admin_DescribeFeaturesResult_t *result = kafka_admin_Admin_describe_features_with_options(admin, options);
    kafka_admin_DescribeFeaturesOptions_destroy(options);
    kafka_common_KafkaFuture_t *future = kafka_admin_DescribeFeaturesResult_feature_metadata(result);
    kafka_common_Error_t *error = NULL;
    const kafka_admin_FeatureMetadata_t *metadata = kafka_common_KafkaFuture_get(future, NULL, &error);
    int status = 0;
    if (error != NULL) {
        status = admin_error(error);
    } else {
        int64_t epoch = kafka_admin_FeatureMetadata_finalized_features_epoch(metadata);
        if (epoch >= 0) {
            printf("Finalized features epoch: %" PRId64 "\n", epoch);
        } else {
            printf("Finalized features epoch: none\n");
        }
        /* Both maps are sorted by feature name. */
        kafka_Map_t *finalized = kafka_admin_FeatureMetadata_finalized_features(metadata);
        for (int32_t i = 0; i < kafka_Map_size(finalized); i++) {
            const kafka_admin_FinalizedVersionRange_t *range = kafka_Map_value(finalized, i);
            printf("Finalized feature %s: min level %d, max level %d\n", (const char *)kafka_Map_key(finalized, i),
                   kafka_admin_FinalizedVersionRange_min_version_level(range),
                   kafka_admin_FinalizedVersionRange_max_version_level(range));
        }
        kafka_Map_destroy(finalized);
        kafka_Map_t *supported = kafka_admin_FeatureMetadata_supported_features(metadata);
        for (int32_t i = 0; i < kafka_Map_size(supported); i++) {
            const kafka_admin_SupportedVersionRange_t *range = kafka_Map_value(supported, i);
            printf("Supported feature %s: min version %d, max version %d\n", (const char *)kafka_Map_key(supported, i),
                   kafka_admin_SupportedVersionRange_min_version(range),
                   kafka_admin_SupportedVersionRange_max_version(range));
        }
        kafka_Map_destroy(supported);
    }
    kafka_common_KafkaFuture_destroy(future);
    kafka_admin_DescribeFeaturesResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
