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

//! Harness tests for the MockInjector clients
//! ([`KafkaCluster::mock_injector`](crate::common::kafka_cluster::KafkaCluster::mock_injector))
//! and the `mock_interceptors/ProduceErrors.java` interceptor.
//!
//! These are harness tests, not translations of a Java or librdkafka test.
//! They pin what `mock_errors_test` and later fault-injection tests rely on:
//!
//! - a registration acts only on the broker it was uploaded to, so a test can
//!   target the partition leader alone;
//! - `ProduceErrors` fails only the requests of its own `client.id`, so the
//!   other tests sharing a pooled cluster are answered as usual;
//! - unregister, register and delete take effect at once.
//!
//! A producer sends Produce requests only to the partition leader, and the
//! followers copy the log with Fetch requests, so an interceptor on a follower's
//! `handleProduceRequest` never runs. To show it is still installed, and that
//! no request used up its failures, the test then moves the leadership to that
//! broker and expects its errors.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use confluent_kafka::admin::{Admin, NewPartitionReassignment};
use confluent_kafka::common::{ElectionType, TopicPartition};
use multilanguage_test_server::mock_injector::RegistrationState;

use crate::common::cluster_config::ClusterConfig;
use crate::common::mock_injector::{
    DELIVERY_WAIT, MockInjector, RegistrationId, assert_delivered, assert_storage_error, create_admin,
    partition_leader, produce_errors_source, produce_one,
};
use crate::common::test_context::TestContext;
use crate::common::test_utils;

/// How many Produce requests a registration fails: two `retries=1` records'
/// worth, so the case that moves the leadership still finds two left.
const FAILED_PRODUCE_REQUESTS: u32 = 4;

/// A pooled three-broker cluster with a fresh one-partition topic on all three.
async fn setup(base_name: &str) -> (TestContext, Box<dyn Admin>, String) {
    let mut ctx = TestContext::new(ClusterConfig::with_brokers(3)).await;
    let admin = create_admin(&ctx);
    let topic = ctx.topic(base_name);
    test_utils::create_topic(admin.as_ref(), &topic, 1, 3).await;
    test_utils::wait_for_partition_leaders(admin.as_ref(), &topic, 0..1).await;
    (ctx, admin, topic)
}

/// `ProduceErrors.java` failing `client_id`'s next Produce requests with
/// `KAFKA_STORAGE_ERROR`.
fn storage_errors(client_id: &str, count: u32) -> String {
    produce_errors_source(client_id, count, "KAFKA_STORAGE_ERROR")
}

/// The state `injector` lists for `id`, or `None` once it is deleted.
async fn listed_state(injector: &MockInjector, id: &RegistrationId) -> Option<RegistrationState> {
    let listed = injector.list().await.expect("list");
    listed
        .iter()
        .find(|registration| registration.id == id.as_str())
        .map(|registration| registration.state())
}

/// The replica ids of `topic`'s only partition, preferred replica first.
async fn replica_ids(admin: &dyn Admin, topic: &str) -> Vec<i32> {
    let descriptions = admin
        .describe_topics_with_topic_names(&[topic.to_string()])
        .all_topic_names()
        .expect("described by name")
        .get()
        .await
        .expect("describe the topic");
    descriptions[topic].partitions()[0]
        .replicas()
        .iter()
        .map(|node| node.id())
        .collect()
}

/// Makes `broker` the leader of `topic`-0: puts it first in the replica list,
/// then runs a preferred election, and waits for the metadata to name it.
async fn move_leadership(admin: &dyn Admin, topic: &str, broker: i32) {
    let mut replicas = replica_ids(admin, topic).await;
    replicas.retain(|&id| id != broker);
    replicas.insert(0, broker);
    let tp = TopicPartition::new(topic.to_string(), 0);
    admin
        .alter_partition_reassignments(&HashMap::from([(
            tp.clone(),
            Some(NewPartitionReassignment::new(replicas.clone()).expect("non-empty replicas")),
        )]))
        .all()
        .get()
        .await
        .expect("reorder the replicas");
    test_utils::wait_until_true_with_timeout(
        || async { replica_ids(admin, topic).await == replicas },
        &format!("{topic}-0's replicas should become {replicas:?}"),
        DELIVERY_WAIT.as_millis() as u64,
        100,
    )
    .await;
    // Not needed when the controller's own leader rebalance got there first.
    if let Err(error) = admin
        .elect_leaders(ElectionType::Preferred, Some(HashSet::from([tp])))
        .all()
        .get()
        .await
    {
        assert!(error.is_election_not_needed_error(), "preferred election: {error:?}");
    }
    test_utils::wait_until_true_with_timeout(
        || async { partition_leader(admin, topic).await == broker },
        &format!("{topic}-0's leader should become {broker}"),
        DELIVERY_WAIT.as_millis() as u64,
        100,
    )
    .await;
}

/// A registration on one broker acts on that broker only, and only on its
/// own `client.id`.
#[tokio::test]
async fn test_mock_injector_targets_one_broker_and_client() {
    let (mut ctx, admin, topic) = setup("mock_injector_targets").await;

    // On the leader: its client's record fails, another client's is delivered.
    let leader = partition_leader(admin.as_ref(), &topic).await;
    let on_leader = ctx.cluster().mock_injector(leader);
    assert_eq!(on_leader.node_id(), leader);
    let client_id = ctx.client_id("on_leader");
    let id = on_leader
        .upload(&storage_errors(&client_id, FAILED_PRODUCE_REQUESTS))
        .await
        .expect("upload to the leader");
    let other_client = produce_one(&ctx, &topic, &ctx.client_id("other_client"), 1).await;
    let delivery = produce_one(&ctx, &topic, &client_id, 1).await;
    on_leader.delete(&id).await.expect("delete on the leader");
    assert_delivered(other_client, "on the leader, another client.id");
    assert_storage_error(delivery, "on the leader, retries=1");

    // On a follower: no Produce request reaches it, so the record is delivered.
    let follower = ctx
        .cluster()
        .broker_ids()
        .into_iter()
        .find(|&id| id != leader)
        .expect("a three-broker cluster has a broker that is not the leader");
    let on_follower = ctx.cluster().mock_injector(follower);
    let client_id = ctx.client_id("on_follower");
    let id = on_follower
        .upload(&storage_errors(&client_id, FAILED_PRODUCE_REQUESTS))
        .await
        .expect("upload to a follower");
    let delivery = produce_one(&ctx, &topic, &client_id, 1).await;
    assert_delivered(delivery, "on a follower, retries=1");

    // Once that broker leads, the same registration fails the record: it was
    // installed all along, and the delivered record used none of its failures.
    move_leadership(admin.as_ref(), &topic, follower).await;
    let delivery = produce_one(&ctx, &topic, &client_id, 1).await;
    on_follower.delete(&id).await.expect("delete on the new leader");
    assert_storage_error(delivery, "on the follower once it leads, retries=1");

    admin.close_with_timeout(Duration::from_secs(5)).await;
    ctx.cleanup().await;
}

/// Unregister, register and delete take effect for the next request, and
/// `list` reports each state.
#[tokio::test]
async fn test_mock_injector_registration_lifecycle() {
    let (mut ctx, admin, topic) = setup("mock_injector_lifecycle").await;
    let leader = partition_leader(admin.as_ref(), &topic).await;
    let on_leader = ctx.cluster().mock_injector(leader);
    let client_id = ctx.client_id("lifecycle");
    // Enough failures for every failed record below.
    let id = on_leader
        .upload(&storage_errors(&client_id, 100))
        .await
        .expect("upload to the leader");

    assert_eq!(listed_state(&on_leader, &id).await, Some(RegistrationState::Registered));
    assert_storage_error(produce_one(&ctx, &topic, &client_id, 1).await, "uploaded");

    on_leader.unregister(&id).await.expect("unregister");
    assert_eq!(listed_state(&on_leader, &id).await, Some(RegistrationState::Unregistered));
    assert_delivered(produce_one(&ctx, &topic, &client_id, 1).await, "unregistered");

    on_leader.register(&id).await.expect("register");
    assert_eq!(listed_state(&on_leader, &id).await, Some(RegistrationState::Registered));
    assert_storage_error(produce_one(&ctx, &topic, &client_id, 1).await, "registered again");

    on_leader.delete(&id).await.expect("delete");
    assert_eq!(listed_state(&on_leader, &id).await, None);
    assert_delivered(produce_one(&ctx, &topic, &client_id, 1).await, "deleted");

    admin.close_with_timeout(Duration::from_secs(5)).await;
    ctx.cleanup().await;
}
