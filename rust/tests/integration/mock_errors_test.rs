// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Errors injected into the brokers' answers through the MockInjector agent.
//!
//! Replicates librdkafka's `0117-mock_errors.c`, `do_test_producer_storage_error`:
//! the next three Produce requests fail with `KAFKA_STORAGE_ERROR`, so a
//! producer with `retries=1` fails the record with that error, and one with
//! `retries=10` delivers it.
//!
//! librdkafka pushes the three errors onto the mock cluster's single Produce
//! queue. Here each broker runs its own instance of the interceptor
//! (`mock_interceptors/ProduceErrors.java`), with its own counter of three;
//! only the partition leader receives Produce requests, so the record sees
//! exactly three failures either way. `retries=1` makes two attempts, both
//! failed; with `retries=10` the fourth attempt succeeds. The waits leave a
//! margin over the retry backoff, since the producer also refreshes its
//! metadata after each `KAFKA_STORAGE_ERROR`.
//!
//! The test runs on a pooled three-broker cluster, shared with other tests.
//! The interceptor fails only the requests of one `client.id`, unique to each
//! sub-test's producer, so the other tests' clients are answered as usual.
//! librdkafka's mock cluster belongs to the test, so its errors reach every
//! client; each sub-test here has a single producer, so the record sees the
//! same answers. Each sub-test deletes its registration before the next
//! uploads a fresh one: the counters belong to a registration.
//!
//! `mock_injector_test` checks the harness this test relies on: that one
//! broker can be targeted, that other clients are not affected, and the
//! registration lifecycle.

use std::time::Duration;

use crate::common::cluster_config::ClusterConfig;
use crate::common::mock_injector::{
    assert_delivered, assert_storage_error, create_admin, produce_errors_source, produce_one,
};
use crate::common::test_context::TestContext;
use crate::common::test_utils;

/// librdkafka's topic name, made unique to the test by [`TestContext::topic`].
const TOPIC: &str = "mytopic";
/// How many Produce requests each registration fails, as librdkafka pushes three errors.
const FAILED_PRODUCE_REQUESTS: u32 = 3;

/// `do_test_producer_storage_error(too_few_retries)`, for both values: every
/// broker fails its next three Produce requests from the sub-test's
/// `client.id`.
#[tokio::test]
async fn test_producer_storage_error() {
    let mut ctx = TestContext::new(ClusterConfig::with_brokers(3)).await;
    let admin = create_admin(&ctx);
    let topic = ctx.topic(TOPIC);
    test_utils::create_topic(admin.as_ref(), &topic, 1, 3).await;
    test_utils::wait_for_partition_leaders(admin.as_ref(), &topic, 0..1).await;

    let all = ctx.cluster().mock_injector_all();
    for (retries, too_few_retries) in [(1, true), (10, false)] {
        let client_id = ctx.client_id(&format!("retries_{retries}"));
        let source = produce_errors_source(&client_id, FAILED_PRODUCE_REQUESTS, "KAFKA_STORAGE_ERROR");
        let registration = all.upload(&source).await.expect("upload to every broker");
        let delivery = produce_one(&ctx, &topic, &client_id, retries).await;
        all.delete(&registration).await.expect("delete on every broker");
        if too_few_retries {
            assert_storage_error(delivery, "retries=1");
        } else {
            assert_delivered(delivery, "retries=10: the fourth attempt");
        }
    }

    admin.close_with_timeout(Duration::from_secs(5)).await;
    ctx.cleanup().await;
}
