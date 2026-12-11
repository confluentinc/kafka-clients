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
 * Describes the cluster with `kafka_admin_Admin_describe_cluster_with_options`:
 * its id, the controller and the brokers. With `--authorized-operations` the
 * broker also returns the operations the caller may perform on the cluster,
 * and with `--fenced` the brokers list includes the fenced ones.
 *
 *     admin_describe_cluster --authorized-operations
 */

#include <stdio.h>
#include <stdlib.h>

#include "common.h"

static const char USAGE[] = "usage: admin_describe_cluster [-X key=value]... [--authorized-operations] [--fenced]";

/* `<id> at <host>:<port>[, rack <rack>][, fenced]`, freed with free(). */
static char *node(const kafka_common_Node_t *node) {
    char *rack = kafka_common_Node_has_rack(node) ? admin_format(", rack %s", kafka_common_Node_rack(node))
                                                  : admin_format("%s", "");
    char *text = admin_format("%d at %s:%d%s%s", kafka_common_Node_id(node), kafka_common_Node_host(node),
                              kafka_common_Node_port(node), rack, kafka_common_Node_is_fenced(node) ? ", fenced" : "");
    free(rack);
    return text;
}

static int by_id(const void *left, const void *right) {
    int32_t a = kafka_common_Node_id(*(const kafka_common_Node_t *const *)left);
    int32_t b = kafka_common_Node_id(*(const kafka_common_Node_t *const *)right);
    return (a > b) - (a < b);
}

static int describe(const kafka_admin_DescribeClusterResult_t *result) {
    kafka_common_Error_t *error = NULL;
    kafka_common_KafkaFuture_t *future = kafka_admin_DescribeClusterResult_cluster_id(result);
    const char *cluster_id = kafka_common_KafkaFuture_get(future, NULL, &error);
    if (error != NULL) {
        kafka_common_KafkaFuture_destroy(future);
        return admin_error(error);
    }
    printf("Cluster id: %s\n", cluster_id);
    kafka_common_KafkaFuture_destroy(future);

    future = kafka_admin_DescribeClusterResult_controller(result);
    const kafka_common_Node_t *controller = kafka_common_KafkaFuture_get(future, NULL, &error);
    if (error != NULL) {
        kafka_common_KafkaFuture_destroy(future);
        return admin_error(error);
    }
    if (controller != NULL) {
        char *text = node(controller);
        printf("Controller: %s\n", text);
        free(text);
    } else {
        printf("Controller: none\n");
    }
    kafka_common_KafkaFuture_destroy(future);

    future = kafka_admin_DescribeClusterResult_nodes(result);
    const kafka_List_t *nodes = kafka_common_KafkaFuture_get(future, NULL, &error);
    if (error != NULL) {
        kafka_common_KafkaFuture_destroy(future);
        return admin_error(error);
    }
    int32_t count = kafka_List_size(nodes);
    const kafka_common_Node_t **sorted = calloc((size_t)count + 1, sizeof *sorted);
    for (int32_t i = 0; i < count; i++) {
        sorted[i] = kafka_List_get(nodes, i);
    }
    qsort(sorted, (size_t)count, sizeof *sorted, by_id);
    for (int32_t i = 0; i < count; i++) {
        char *text = node(sorted[i]);
        printf("Broker %s\n", text);
        free(text);
    }
    free(sorted);
    kafka_common_KafkaFuture_destroy(future);

    /* Absent unless the operations were asked for. */
    future = kafka_admin_DescribeClusterResult_authorized_operations(result);
    const kafka_List_t *operations = kafka_common_KafkaFuture_get(future, NULL, &error);
    if (error != NULL) {
        kafka_common_KafkaFuture_destroy(future);
        return admin_error(error);
    }
    if (operations != NULL) {
        printf("Authorized operations: ");
        for (int32_t i = 0; i < kafka_List_size(operations); i++) {
            printf("%s%s", i > 0 ? ", " : "",
                   admin_owned(kafka_common_acl_AclOperation_to_string(kafka_List_get(operations, i))));
        }
        printf("\n");
    }
    kafka_common_KafkaFuture_destroy(future);
    return 0;
}

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    bool include_authorized_operations;
    bool include_fenced_brokers;
    char **positional;
    size_t count;
    if (admin_args_flag(args, "authorized-operations", &include_authorized_operations) != 0 ||
        admin_args_flag(args, "fenced", &include_fenced_brokers) != 0 ||
        admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count != 0) {
        return admin_usage("unexpected argument");
    }

    kafka_admin_DescribeClusterOptions_t *options = kafka_admin_DescribeClusterOptions_new();
    kafka_admin_DescribeClusterOptions_set_include_authorized_operations(options, include_authorized_operations);
    kafka_admin_DescribeClusterOptions_set_include_fenced_brokers(options, include_fenced_brokers);
    kafka_admin_DescribeClusterResult_t *result = kafka_admin_Admin_describe_cluster_with_options(admin, options);
    kafka_admin_DescribeClusterOptions_destroy(options);
    int status = describe(result);
    kafka_admin_DescribeClusterResult_destroy(result);
    return status;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
