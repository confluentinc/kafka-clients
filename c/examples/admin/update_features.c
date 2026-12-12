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
 * Updates finalized feature version levels with
 * `kafka_admin_Admin_update_features_with_options`. Each update names a
 * feature, its new max version level and how it may change: `upgrade`,
 * `safe_downgrade` (refused when it could lose metadata) or
 * `unsafe_downgrade`. A max level of 0 with a downgrade disables the feature.
 * With `--validate-only` the controller checks the updates without applying
 * them.
 *
 * The controller applies the updates in one request; each feature still
 * reports its own outcome. `admin_describe_features` prints the current
 * levels and the supported ranges.
 *
 *     admin_update_features --validate-only metadata.version 27 upgrade
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

static const char USAGE[] = "usage: admin_update_features [-X key=value]... [--validate-only] "
                            "(<feature> <max_level> <upgrade|safe_downgrade|unsafe_downgrade>)...";

static void destroy_updates(kafka_admin_FeatureUpdate_t **updates, size_t count) {
    for (size_t i = 0; i < count; i++) {
        kafka_admin_FeatureUpdate_destroy(updates[i]);
    }
    free(updates);
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool validate_only;
    char **positional;
    size_t count;
    if (admin_args_flag(args, "validate-only", &validate_only) != 0 ||
        admin_args_positional(args, &positional, &count) != 0 || admin_groups(count, 3, true) != 0) {
        return ADMIN_STOP;
    }
    size_t groups = count / 3;
    kafka_admin_FeatureUpdate_t **updates = calloc(groups, sizeof *updates);
    for (size_t i = 0; i < groups; i++) {
        const char *name = positional[3 * i];
        int16_t max_level;
        if (admin_parse_i16("max version level", positional[3 * i + 1], &max_level) != 0) {
            destroy_updates(updates, i);
            return ADMIN_STOP;
        }
        static const char *const names[] = {"upgrade", "safe_downgrade", "unsafe_downgrade"};
        size_t index;
        if (admin_choose("upgrade type", positional[3 * i + 2], names, 3, &index) != 0) {
            destroy_updates(updates, i);
            return ADMIN_STOP;
        }
        const kafka_admin_FeatureUpdate_UpgradeType_t *types[] = {
            kafka_admin_FeatureUpdate_UpgradeType_upgrade(),
            kafka_admin_FeatureUpdate_UpgradeType_safe_downgrade(),
            kafka_admin_FeatureUpdate_UpgradeType_unsafe_downgrade(),
        };
        kafka_common_Error_t *error = NULL;
        updates[i] = kafka_admin_FeatureUpdate_new(max_level, types[index], &error);
        if (error != NULL) {
            char *description = admin_describe(error);
            admin_usage("%s", description);
            free(description);
            kafka_common_Error_destroy(error);
            destroy_updates(updates, i);
            return ADMIN_STOP;
        }
        for (size_t j = 0; j < i; j++) {
            if (strcmp(positional[3 * j], name) == 0) {
                destroy_updates(updates, i + 1);
                return admin_usage("feature %s given twice", name);
            }
        }
    }

    kafka_Map_t *feature_updates = kafka_Map_new();
    for (size_t i = 0; i < groups; i++) {
        kafka_Map_put(feature_updates, positional[3 * i], updates[i]);
    }
    kafka_admin_UpdateFeaturesOptions_t *options = kafka_admin_UpdateFeaturesOptions_new();
    kafka_admin_UpdateFeaturesOptions_set_validate_only(options, validate_only);
    /* Unlike most RPCs this one checks its arguments before sending. */
    kafka_common_Error_t *error = NULL;
    kafka_admin_UpdateFeaturesResult_t *result =
        kafka_admin_Admin_update_features_with_options(admin, feature_updates, options, &error);
    kafka_admin_UpdateFeaturesOptions_destroy(options);
    kafka_Map_destroy(feature_updates);
    if (error != NULL) {
        destroy_updates(updates, groups);
        return admin_error(error);
    }
    kafka_Map_t *values = kafka_admin_UpdateFeaturesResult_values(result);
    for (size_t i = 0; i < groups; i++) {
        const char *name = positional[3 * i];
        kafka_common_KafkaFuture_get(kafka_Map_get(values, (void *)name), NULL, &error);
        if (error == NULL) {
            printf("Feature %s %s: max level %d\n", name, validate_only ? "validated" : "updated",
                   kafka_admin_FeatureUpdate_max_version_level(updates[i]));
        } else {
            admin_fail(error, "Failed to update feature %s", name);
            kafka_common_Error_destroy(error);
            error = NULL;
        }
    }
    kafka_Map_destroy(values);
    kafka_admin_UpdateFeaturesResult_destroy(result);
    destroy_updates(updates, groups);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
