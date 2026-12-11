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

//! Clients of the MockInjector agent that runs inside every node of the
//! integration-test broker image (`tools/mockinjector`).
//!
//! The agent compiles the Java source of a `MockInterceptor` inside the broker
//! JVM and installs it, so a test can make a broker answer as it needs (an
//! error code, a delay) without changing Kafka. A [`MockInjector`] is the
//! client of one node ([`super::kafka_cluster::KafkaCluster::mock_injector`]);
//! a [`ClusterMockInjector`] holds one per node and applies each operation to
//! every node ([`super::kafka_cluster::KafkaCluster::mock_injector_all`]), for
//! a behaviour that must not depend on which broker a request reaches.
//!
//! An interceptor changes the broker for every client of it, and pooled
//! clusters are shared by tests running in parallel. So an interceptor acts
//! only on the requests of the test's own clients, which it tells apart by
//! their `client.id` (`TestContext::client_id`, read in the advice from
//! `org.apache.kafka.network.Request#context()`), or the test runs on a
//! dedicated cluster (`ClusterConfig { dedicated: true, .. }`). Delete the
//! registration at the end of the test. Each registration has its own state,
//! so a new upload starts from a fresh interceptor instance.
//!
//! The helpers at the end build `mock_interceptors/ProduceErrors.java` and
//! produce librdkafka 0117's record with it: `mock_errors_test` (the 0117
//! port) and `mock_injector_test` (the harness tests) share them.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::time::Duration;

use confluent_kafka::admin::{Admin, AdminClient, AdminClientConfig};
use confluent_kafka::common::Error;
use confluent_kafka::common::serialization::ByteArraySerializer;
use confluent_kafka::producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord};

use multilanguage_test_server::mock_injector::mock_injector_service_client::MockInjectorServiceClient;
use multilanguage_test_server::mock_injector::{
    DeleteRequest, ListRequest, RegisterRequest, RegistrationInfo, UnregisterRequest, UploadRequest,
};
use tonic::transport::{Channel, Endpoint};

use super::test_context::TestContext;

/// The id a node's MockInjector assigned to an uploaded interceptor.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RegistrationId(String);

impl RegistrationId {
    /// The id as the agent returned it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for RegistrationId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// The client of one node's MockInjector gRPC server.
///
/// It connects at its first call, and reconnects after its node restarts. The
/// registrations do not survive a restart: they live in the broker JVM.
#[derive(Clone, Debug)]
pub struct MockInjector {
    node_id: i32,
    client: MockInjectorServiceClient<Channel>,
}

impl MockInjector {
    /// A lazily connected client of `node_id`'s MockInjector, mapped to the
    /// host loopback `port`.
    pub(crate) fn new(node_id: i32, port: u16) -> Self {
        let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
            .expect("a loopback endpoint is a valid URI")
            .connect_lazy();
        Self { node_id, client: MockInjectorServiceClient::new(channel) }
    }

    /// The id of the node this client reaches.
    pub fn node_id(&self) -> i32 {
        self.node_id
    }

    /// Uploads the Java source of a `MockInterceptor`, which the node compiles
    /// and installs at once.
    ///
    /// # Errors
    ///
    /// The node id and the gRPC status message: the compiler errors for a
    /// source that does not compile, or why the node cannot be reached.
    pub async fn upload(&self, source: &str) -> Result<RegistrationId, String> {
        let request = UploadRequest { source: source.to_owned(), class_name: None };
        self.client
            .clone()
            .upload(request)
            .await
            .map(|response| RegistrationId(response.into_inner().id))
            .map_err(|status| self.failure("upload", &status))
    }

    /// Registers the interceptor again after [`Self::unregister`].
    ///
    /// # Errors
    ///
    /// The node id and the gRPC status message.
    pub async fn register(&self, id: &RegistrationId) -> Result<(), String> {
        let request = RegisterRequest { id: id.0.clone() };
        self.client
            .clone()
            .register(request)
            .await
            .map(drop)
            .map_err(|status| self.failure("register", &status))
    }

    /// Unregisters the interceptor, restoring the broker's bytecode and keeping
    /// the compiled class for [`Self::register`].
    ///
    /// # Errors
    ///
    /// The node id and the gRPC status message.
    pub async fn unregister(&self, id: &RegistrationId) -> Result<(), String> {
        let request = UnregisterRequest { id: id.0.clone() };
        self.client
            .clone()
            .unregister(request)
            .await
            .map(drop)
            .map_err(|status| self.failure("unregister", &status))
    }

    /// Unregisters the interceptor if needed and drops it.
    ///
    /// # Errors
    ///
    /// The node id and the gRPC status message.
    pub async fn delete(&self, id: &RegistrationId) -> Result<(), String> {
        let request = DeleteRequest { id: id.0.clone() };
        self.client
            .clone()
            .delete(request)
            .await
            .map(drop)
            .map_err(|status| self.failure("delete", &status))
    }

    /// Every registration on the node that is not deleted.
    ///
    /// # Errors
    ///
    /// The node id and the gRPC status message.
    pub async fn list(&self) -> Result<Vec<RegistrationInfo>, String> {
        self.client
            .clone()
            .list(ListRequest {})
            .await
            .map(|response| response.into_inner().registrations)
            .map_err(|status| self.failure("list", &status))
    }

    fn failure(&self, operation: &str, status: &tonic::Status) -> String {
        format!("MockInjector {operation} on node {} failed: {}", self.node_id, status.message())
    }
}

/// One interceptor uploaded to every node by [`ClusterMockInjector::upload`]:
/// the id each node assigned, in node-id order.
///
/// Each node runs its own instance of the interceptor, with its own state.
#[derive(Clone, Debug)]
pub struct ClusterRegistration {
    ids: Vec<(i32, RegistrationId)>,
}

impl ClusterRegistration {
    /// The `(node id, registration id)` pairs, in node-id order.
    pub fn ids(&self) -> &[(i32, RegistrationId)] {
        &self.ids
    }
}

/// One [`MockInjector`] per node of a cluster, in node-id order.
///
/// Each operation acts on every node, in that order, so a node that is down
/// fails it.
#[derive(Clone, Debug)]
pub struct ClusterMockInjector {
    injectors: Vec<MockInjector>,
}

impl ClusterMockInjector {
    /// The clients `injectors`, which the caller gives in node-id order.
    pub(crate) fn new(injectors: Vec<MockInjector>) -> Self {
        Self { injectors }
    }

    /// The per-node clients, in node-id order.
    pub fn injectors(&self) -> &[MockInjector] {
        &self.injectors
    }

    /// Uploads the Java source of a `MockInterceptor` to every node, where it is
    /// compiled and installed at once.
    ///
    /// # Errors
    ///
    /// If a node refuses the source or cannot be reached, the uploads already
    /// made on the other nodes are deleted, and the error names the failing node
    /// id and its gRPC status message (and any deletion that failed).
    pub async fn upload(&self, source: &str) -> Result<ClusterRegistration, String> {
        let mut registration = ClusterRegistration { ids: Vec::with_capacity(self.injectors.len()) };
        for injector in &self.injectors {
            match injector.upload(source).await {
                Ok(id) => registration.ids.push((injector.node_id(), id)),
                Err(mut message) => {
                    if let Err(cleanup) = self.delete(&registration).await {
                        let _ = write!(message, "; deleting the earlier uploads also failed: {cleanup}");
                    }
                    return Err(message);
                },
            }
        }
        Ok(registration)
    }

    /// Registers each node's id again after [`Self::unregister`].
    ///
    /// # Errors
    ///
    /// Every node is tried; the error lists each one that failed.
    pub async fn register(&self, registration: &ClusterRegistration) -> Result<(), String> {
        let mut failures = Vec::new();
        for (node_id, id) in &registration.ids {
            if let Err(err) = self.injector(*node_id).register(id).await {
                failures.push(err);
            }
        }
        joined(failures)
    }

    /// Unregisters each node's id.
    ///
    /// # Errors
    ///
    /// Every node is tried; the error lists each one that failed.
    pub async fn unregister(&self, registration: &ClusterRegistration) -> Result<(), String> {
        let mut failures = Vec::new();
        for (node_id, id) in &registration.ids {
            if let Err(err) = self.injector(*node_id).unregister(id).await {
                failures.push(err);
            }
        }
        joined(failures)
    }

    /// Deletes each node's id.
    ///
    /// # Errors
    ///
    /// Every node is tried; the error lists each one that failed.
    pub async fn delete(&self, registration: &ClusterRegistration) -> Result<(), String> {
        let mut failures = Vec::new();
        for (node_id, id) in &registration.ids {
            if let Err(err) = self.injector(*node_id).delete(id).await {
                failures.push(err);
            }
        }
        joined(failures)
    }

    fn injector(&self, node_id: i32) -> &MockInjector {
        self.injectors
            .iter()
            .find(|injector| injector.node_id() == node_id)
            .unwrap_or_else(|| panic!("the registration names node {node_id}, which this cluster does not have"))
    }
}

/// `Ok` when nothing failed, else every failure, joined.
fn joined(failures: Vec<String>) -> Result<(), String> {
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

/// `ProduceErrors.java`, with the client id, the count and the error as placeholders.
const PRODUCE_ERRORS_SOURCE: &str = include_str!("../integration/mock_interceptors/ProduceErrors.java");

/// The bound on one record's delivery: four attempts with a 500 ms backoff,
/// plus the metadata refreshes, take a few seconds.
pub const DELIVERY_WAIT: Duration = Duration::from_secs(30);

/// `ProduceErrors.java` failing the next `count` Produce requests from
/// `client_id` with `error` (an `org.apache.kafka.common.protocol.Errors`
/// constant).
pub fn produce_errors_source(client_id: &str, count: u32, error: &str) -> String {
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

/// An admin client of the test's cluster.
pub fn create_admin(ctx: &TestContext) -> Box<dyn Admin> {
    let mut props = HashMap::new();
    ctx.configure(&mut props);
    AdminClient::create(AdminClientConfig::new(&props).expect("valid admin config")).expect("admin client")
}

/// The leader of `topic`'s only partition, retried until the metadata names one.
pub async fn partition_leader(admin: &dyn Admin, topic: &str) -> i32 {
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

/// Produces librdkafka's one record (value `hi`) to `topic` as `client_id`
/// and waits for its delivery: the offset, or the error that failed it.
pub async fn produce_one(ctx: &TestContext, topic: &str, client_id: &str, retries: u32) -> Result<i64, Error> {
    let producer = create_producer(ctx, client_id, retries);
    let record = ProducerRecord::new(topic.to_string(), Some(b"hi".to_vec()));
    let future = <KafkaProducer<Vec<u8>, Vec<u8>> as Producer<Vec<u8>, Vec<u8>>>::send(&producer, record)
        .await
        .expect("send hands the record over");
    let delivery = future.get_with_timeout(DELIVERY_WAIT).await.map(|metadata| metadata.offset());
    producer.close().await.expect("close");
    delivery
}

/// Asserts that `delivery` is a delivered record: `case` names it in the messages.
pub fn assert_delivered(delivery: Result<i64, Error>, case: &str) {
    let offset = delivery.unwrap_or_else(|error| panic!("{case}: the record must be delivered, got {error:?}"));
    assert!(offset >= 0, "{case}: offset {offset}");
}

/// Asserts that `delivery` failed with `KAFKA_STORAGE_ERROR`: `case` names it
/// in the messages.
pub fn assert_storage_error(delivery: Result<i64, Error>, case: &str) {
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
