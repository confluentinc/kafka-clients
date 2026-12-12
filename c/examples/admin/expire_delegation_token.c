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
 * Expires a delegation token with
 * `kafka_admin_Admin_expire_delegation_token_with_options` and prints its new
 * expiry timestamp. The token is named by its HMAC in hexadecimal, as
 * `admin_create_delegation_token` prints it. Without `--period-ms` (or with a
 * negative one) the token expires at once; otherwise it expires that many
 * milliseconds from now.
 *
 * Only the owner or a renewer may expire a token, over a connection
 * authenticated with SASL (not with a delegation token) or two-way TLS.
 *
 *     admin_expire_delegation_token -X security.protocol=SASL_PLAINTEXT ... <hmac_hex>
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#include "common.h"

static const char USAGE[] = "usage: admin_expire_delegation_token [-X key=value]... [--period-ms=<ms>] <hmac_hex>";

static int run(const kafka_admin_Admin_t *admin, admin_args_t *args) {
    const char *period_text;
    int64_t period_ms = 0;
    char **positional;
    size_t count;
    if (admin_args_value(args, "period-ms", &period_text) != 0 ||
        (period_text != NULL && admin_parse_i64("expiry period", period_text, &period_ms) != 0) ||
        admin_args_positional(args, &positional, &count) != 0) {
        return ADMIN_STOP;
    }
    if (count != 1) {
        return admin_usage("expected exactly one HMAC");
    }
    uint8_t *hmac;
    size_t len;
    if (admin_from_hex(positional[0], &hmac, &len) != 0) {
        return ADMIN_STOP;
    }

    kafka_admin_ExpireDelegationTokenOptions_t *options = kafka_admin_ExpireDelegationTokenOptions_new();
    if (period_text != NULL) {
        kafka_admin_ExpireDelegationTokenOptions_set_expiry_time_period_ms(options, period_ms);
    }
    kafka_Bytes_t hmac_bytes = {hmac, (int32_t)len};
    kafka_admin_ExpireDelegationTokenResult_t *result =
        kafka_admin_Admin_expire_delegation_token_with_options(admin, hmac_bytes, options);
    kafka_admin_ExpireDelegationTokenOptions_destroy(options);
    free(hmac);
    kafka_common_Error_t *error = NULL;
    const int64_t *expiry_timestamp =
        kafka_common_KafkaFuture_get(kafka_admin_ExpireDelegationTokenResult_expiry_timestamp(result), NULL, &error);
    if (error != NULL) {
        kafka_admin_ExpireDelegationTokenResult_destroy(result);
        return admin_error(error);
    }
    printf("Delegation token expired, expiry timestamp: %" PRId64 "\n", *expiry_timestamp);
    kafka_admin_ExpireDelegationTokenResult_destroy(result);
    return 0;
}

int main(int argc, char **argv) {
    return admin_main(argc, argv, USAGE, run);
}
