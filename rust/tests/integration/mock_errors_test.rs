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
//! Two sub-tests beyond librdkafka's check that one broker can be targeted:
//! injecting on the leader alone fails a `retries=1` record as before, while
//! injecting on a broker that is not the leader leaves it unaffected.
//!
//! The test runs on a pooled three-broker cluster, shared with other tests.
//! The interceptor fails only the requests of one `client.id`, unique to each
//! sub-test's producer, so the other tests' clients are answered as usual.
//! librdkafka's mock cluster belongs to the test, so its errors reach every
//! client; each sub-test here has a single producer, so the record sees the
//! same answers. Each sub-test deletes its registration before the next
//! uploads a fresh one: the counters belong to a registration. The leader-only
//! sub-test also sends a record from another `client.id` while the mock is
//! active, and expects it delivered.

use std::collections::HashMap;
use std::time::Duration;

use confluent_kafka::admin::Admin;
use confluent_kafka::admin::AdminClient;
use confluent_kafka::admin::AdminClientConfig;
use confluent_kafka::common::serialization::ByteArraySerializer;
use confluent_kafka::producer::KafkaProducer;
use confluent_kafka::producer::Producer;
use confluent_kafka::producer::ProducerConfig;
use confluent_kafka::producer::ProducerRecord;

use crate::common::cluster_config::ClusterConfig;
use crate::common::test_context::TestContext;
use crate::common::test_utils;

/// The interceptor, with the client id, `COUNT` and the error as placeholders.
const PRODUCE_ERRORS_SOURCE: &str = include_str!("mock_interceptors/ProduceErrors.java");
/// librdkafka's topic name, made unique to the test by [`TestContext::topic`].
const TOPIC: &str = "mytopic";
/// How many Produce requests each registration fails, as librdkafka pushes three errors.
const FAILED_PRODUCE_REQUESTS: u32 = 3;
/// The bound on one record's delivery: four attempts with a 500 ms backoff,
/// plus the metadata refreshes, take a few seconds.
const DELIVERY_WAIT: Duration = Duration::from_secs(30);

/// `ProduceErrors.java` failing the next `count` Produce requests from
/// `client_id` with `error` (an `org.apache.kafka.common.protocol.Errors`
/// constant).
fn produce_errors_source(client_id: &str, count: u32, error: &str) -> String {
    const CLIENT_ID: &str = "CLIENT_ID = \"mocked-client\";";
    const COUNT: &str = "COUNT = 3;";
    const ERROR: &str = "Errors.KAFKA_STORAGE_ERROR";
    for placeholder in [CLIENT_ID, COUNT, ERROR] {
        assert_eq!(
            PRODUCE_ERRORS_SOURCE.matches(placeholder).count(),
            1,
            "ProduceErrors.java has one {placeholder}"
        );
    }
    // A test prefix is `[a-zA-Z0-9._-]`, so it needs no escaping in a Java string.
    assert!(
        client_id.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c)),
        "client id {client_id}"
    );
    PRODUCE_ERRORS_SOURCE
        .replace(CLIENT_ID, &format!("CLIENT_ID = \"{client_id}\";"))
        .replace(COUNT, &format!("COUNT = {count};"))
        .replace(ERROR, &format!("Errors.{error}"))
}

/// A pooled cluster: the interceptor's client-id filter keeps it from the
/// other tests sharing it.
fn mock_errors_cluster() -> ClusterConfig {
    ClusterConfig::with_brokers(3)
}

fn create_admin(ctx: &TestContext) -> Box<dyn Admin> {
    let mut props = HashMap::new();
    ctx.configure(&mut props);
    AdminClient::create(AdminClientConfig::new(&props).expect("valid admin config")).expect("admin client")
}

/// librdkafka's producer: `retries` and `retry.backoff.ms=500`, with the
/// `client_id` the interceptor matches.
fn create_producer(ctx: &TestContext, client_id: &str, retries: u32) -> KafkaProducer<Vec<u8>, Vec<u8>> {
    let mut props = HashMap::from([
        ("client.id".to_string(), client_id.to_string()),
        ("retries".to_string(), retries.to_string()),
        ("retry.backoff.ms".to_string(), "500".to_string()),
    ]);
    ctx.configure(&mut props);
    KafkaProducer::new(
        ProducerConfig::new(&props).expect("valid producer config"),
        ByteArraySerializer::default(),
        ByteArraySerializer::default(),
    )
    .expect("producer")
}

/// The leader of `topic`'s only partition, retried until the metadata names one.
async fn partition_leader(admin: &dyn Admin, topic: &str) -> i32 {
    let deadline = tokio::time::Instant::now() + DELIVERY_WAIT;
    loop {
        let described = admin
            .describe_topics_with_topic_names(&[topic.to_string()])
            .all_topic_names()
            .expect("described by name")
            .get()
            .await;
        let leader = described.as_ref().ok().and_then(|descriptions| {
            descriptions
                .get(topic)
                .and_then(|description| description.partitions().first())
                .and_then(|partition| partition.leader())
                .map(|node| node.id())
        });
        if let Some(leader) = leader {
            return leader;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{topic}-0 has no leader after {DELIVERY_WAIT:?}: {described:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Produces librdkafka's one record (value `hi`) to `topic` as `client_id`
/// and waits for its delivery.
async fn produce_one(
    ctx: &TestContext,
    topic: &str,
    client_id: &str,
    retries: u32,
) -> Result<i64, confluent_kafka::common::Error> {
    let producer = create_producer(ctx, client_id, retries);
    let record = ProducerRecord::new(topic.to_string(), Some(b"hi".to_vec()));
    let future = <KafkaProducer<Vec<u8>, Vec<u8>> as Producer<Vec<u8>, Vec<u8>>>::send(&producer, record)
        .await
        .expect("send hands the record over");
    let delivery = future.get_with_timeout(DELIVERY_WAIT).await.map(|metadata| metadata.offset());
    producer.close().await.expect("close");
    delivery
}

fn assert_storage_error(delivery: Result<i64, confluent_kafka::common::Error>, case: &str) {
    let error = delivery.expect_err(&format!("{case}: the record must fail"));
    assert!(
        error.is_kafka_storage_error(),
        "{case}: expected KafkaStorageError, got {error:?}"
    );
    assert_eq!(
        error.to_string(),
        "KafkaStorageError: Disk error when trying to access log file on the disk.",
        "{case}: the error message"
    );
}

/// `do_test_producer_storage_error(too_few_retries)` on every broker, then
/// the same expectations with only the leader, and then only another broker,
/// injecting. Each sub-test's producer has its own `client.id`, the one its
/// registration fails.
#[tokio::test]
async fn test_producer_storage_error() {
    let mut ctx = TestContext::new(mock_errors_cluster()).await;
    let admin = create_admin(&ctx);
    let topic = ctx.topic(TOPIC);
    test_utils::create_topic(admin.as_ref(), &topic, 1, 3).await;
    test_utils::wait_for_partition_leaders(admin.as_ref(), &topic, 0..1).await;
    let source = |client_id: &str| produce_errors_source(client_id, FAILED_PRODUCE_REQUESTS, "KAFKA_STORAGE_ERROR");

    // librdkafka's two sub-tests: every broker fails its next three Produce requests.
    let all = ctx.cluster().mock_injector_all();
    for (retries, too_few_retries) in [(1, true), (10, false)] {
        let client_id = ctx.client_id(&format!("every_broker_retries_{retries}"));
        let registration = all.upload(&source(&client_id)).await.expect("upload to every broker");
        let delivery = produce_one(&ctx, &topic, &client_id, retries).await;
        all.delete(&registration).await.expect("delete on every broker");
        if too_few_retries {
            assert_storage_error(delivery, "every broker, retries=1");
        } else {
            let offset = delivery.expect("every broker, retries=10: the fourth attempt is delivered");
            assert!(offset >= 0, "every broker, retries=10: offset {offset}");
        }
    }

    // Only the leader injects: the record fails as when every broker does.
    let leader = partition_leader(admin.as_ref(), &topic).await;
    let on_leader = ctx.cluster().mock_injector(leader);
    assert_eq!(on_leader.node_id(), leader);
    let client_id = ctx.client_id("leader_only");
    let id = on_leader.upload(&source(&client_id)).await.expect("upload to the leader");
    // Another client, as another test sharing the cluster: answered as usual,
    // and its requests do not use up the mocked client's three errors.
    let unmocked = produce_one(&ctx, &topic, &ctx.client_id("other_client"), 1).await;
    let delivery = produce_one(&ctx, &topic, &client_id, 1).await;
    on_leader.delete(&id).await.expect("delete on the leader");
    let offset = unmocked.expect("leader only, another client.id: not mocked");
    assert!(offset >= 0, "leader only, another client.id: offset {offset}");
    assert_storage_error(delivery, "leader only, retries=1");

    // Only another broker injects: the leader answers, so the record is delivered.
    let other = ctx
        .cluster()
        .broker_ids()
        .into_iter()
        .find(|&id| id != leader)
        .expect("a three-broker cluster has a broker that is not the leader");
    let on_other = ctx.cluster().mock_injector(other);
    let client_id = ctx.client_id("follower_only");
    let id = on_other.upload(&source(&client_id)).await.expect("upload to a follower");
    let delivery = produce_one(&ctx, &topic, &client_id, 1).await;
    let listed = on_other.list().await.expect("list on the follower");
    on_other.delete(&id).await.expect("delete on the follower");
    assert!(
        listed.iter().any(|registration| registration.id == id.as_str()),
        "the follower lists the registration: {listed:?}"
    );
    let offset = delivery.expect("follower only, retries=1: the leader is not mocked");
    assert!(offset >= 0, "follower only, retries=1: offset {offset}");

    admin.close_with_timeout(Duration::from_secs(5)).await;
    ctx.cleanup().await;
}
