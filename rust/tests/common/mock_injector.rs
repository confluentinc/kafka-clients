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

//! The client of the test server's mock injector (`tools/kafka-test-server`).
//!
//! The server compiles the Java source of a `MockInterceptor` and installs it in
//! its brokers, so a test can make a broker answer as it needs (an error code, a
//! delay) without changing Kafka.
//!
//! An interceptor acts on every broker of every cluster of the server, and tests
//! run in parallel. So it acts only on the requests of the test's own clients,
//! which it tells apart by their `client.id` (`TestContext::client_id`, read in
//! the advice from `org.apache.kafka.network.Request#context()`); one that must
//! act on a single broker filters by `kafka.server.KafkaApis#brokerId()` too.
//! Each registration has its own state, so a new upload starts from a fresh
//! interceptor instance.
//!
//! The helpers at the end build the `mock_interceptors/*.java` sources and
//! produce librdkafka 0117's record with it: `mock_errors_test` (the 0117
//! port) and `mock_injector_test` (the harness tests) share them.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use confluent_kafka::admin::{Admin, AdminClient, AdminClientConfig};
use confluent_kafka::common::Error;
use confluent_kafka::common::serialization::ByteArraySerializer;
use confluent_kafka::producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord};

use multilanguage_test_server::kafka_test_server::mock_injector_service_client::MockInjectorServiceClient;
use multilanguage_test_server::kafka_test_server::{
    DeleteRequest, ListRequest, RegisterRequest, RegistrationInfo, UnregisterRequest, UploadRequest,
};

use super::kafka_test_server::KafkaTestServer;
use super::test_context::TestContext;

/// The id the test server assigned to an uploaded interceptor.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RegistrationId(String);

impl RegistrationId {
    /// The id as the server lists it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for RegistrationId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Installs interceptors in the brokers. Its registrations end with it: a drop
/// deletes the ones [`delete`](Self::delete) has not, so a test that fails
/// leaves none behind. They would otherwise outlive the test's cluster.
#[derive(Default)]
pub struct MockInjector {
    registrations: Mutex<HashSet<RegistrationId>>,
}

impl MockInjector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Uploads the Java source of a `MockInterceptor`, which the server compiles
    /// and installs at once.
    ///
    /// # Errors
    ///
    /// The server's message: the compiler errors for a source that does not
    /// compile.
    pub async fn upload(&self, source: &str) -> Result<RegistrationId, String> {
        let request = UploadRequest { source: source.to_owned(), class_name: None };
        let id = KafkaTestServer::get()
            .call(|channel| async move { MockInjectorServiceClient::new(channel).upload(request).await })
            .await
            .map(|response| RegistrationId(response.id))
            .map_err(|message| failure("upload", &message))?;
        self.registrations.lock().unwrap().insert(id.clone());
        Ok(id)
    }

    /// Registers the interceptor again after [`Self::unregister`].
    ///
    /// # Errors
    ///
    /// The server's message.
    pub async fn register(&self, id: &RegistrationId) -> Result<(), String> {
        let request = RegisterRequest { id: id.0.clone() };
        KafkaTestServer::get()
            .call(|channel| async move { MockInjectorServiceClient::new(channel).register(request).await })
            .await
            .map(drop)
            .map_err(|message| failure("register", &message))
    }

    /// Unregisters the interceptor, restoring the brokers' bytecode and keeping
    /// the compiled class for [`Self::register`].
    ///
    /// # Errors
    ///
    /// The server's message.
    pub async fn unregister(&self, id: &RegistrationId) -> Result<(), String> {
        let request = UnregisterRequest { id: id.0.clone() };
        KafkaTestServer::get()
            .call(|channel| async move { MockInjectorServiceClient::new(channel).unregister(request).await })
            .await
            .map(drop)
            .map_err(|message| failure("unregister", &message))
    }

    /// Unregisters the interceptor if needed and drops it.
    ///
    /// # Errors
    ///
    /// The server's message.
    pub async fn delete(&self, id: &RegistrationId) -> Result<(), String> {
        let request = DeleteRequest { id: id.0.clone() };
        KafkaTestServer::get()
            .call(|channel| async move { MockInjectorServiceClient::new(channel).delete(request).await })
            .await
            .map_err(|message| failure("delete", &message))?;
        self.registrations.lock().unwrap().remove(id);
        Ok(())
    }

    /// Every registration on the server that is not deleted, those of other
    /// tests included.
    ///
    /// # Errors
    ///
    /// The server's message.
    pub async fn list(&self) -> Result<Vec<RegistrationInfo>, String> {
        KafkaTestServer::get()
            .call(|channel| async move { MockInjectorServiceClient::new(channel).list(ListRequest {}).await })
            .await
            .map(|response| response.registrations)
            .map_err(|message| failure("list", &message))
    }
}

impl Drop for MockInjector {
    fn drop(&mut self) {
        let registrations = self.registrations.get_mut().unwrap_or_else(PoisonError::into_inner);
        for RegistrationId(id) in registrations.drain() {
            let request = DeleteRequest { id };
            let deleted = KafkaTestServer::get()
                .call_blocking(|channel| async move { MockInjectorServiceClient::new(channel).delete(request).await });
            // Reported only: the test may already be unwinding.
            if let Err(message) = deleted {
                eprintln!("{}", failure("delete", &message));
            }
        }
    }
}

fn failure(operation: &str, message: &str) -> String {
    format!("MockInjector {operation} failed: {message}")
}

/// `ProduceErrors.java`, with the client id, the count and the error as placeholders.
const PRODUCE_ERRORS_SOURCE: &str = include_str!("../integration/mock_interceptors/ProduceErrors.java");

/// `ProduceErrorsOnBroker.java`, with the broker id, the client id and the count
/// as placeholders.
const PRODUCE_ERRORS_ON_BROKER_SOURCE: &str =
    include_str!("../integration/mock_interceptors/ProduceErrorsOnBroker.java");

/// The bound on one record's delivery: four attempts with a 500 ms backoff,
/// plus the metadata refreshes, take a few seconds.
pub const DELIVERY_WAIT: Duration = Duration::from_secs(30);

/// `ProduceErrors.java` failing the next `count` Produce requests from
/// `client_id` with `error` (an `org.apache.kafka.common.protocol.Errors`
/// constant), whichever broker receives them.
pub fn produce_errors_source(client_id: &str, count: u32, error: &str) -> String {
    let source = substitute(PRODUCE_ERRORS_SOURCE, "Errors.KAFKA_STORAGE_ERROR", &format!("Errors.{error}"));
    substitute_client_and_count(&source, client_id, count)
}

/// `ProduceErrorsOnBroker.java` failing the next `count` Produce requests from
/// `client_id` to `broker_id` with `KAFKA_STORAGE_ERROR`.
pub fn produce_errors_on_broker_source(broker_id: i32, client_id: &str, count: u32) -> String {
    let source = substitute(
        PRODUCE_ERRORS_ON_BROKER_SOURCE,
        "BROKER_ID = 0;",
        &format!("BROKER_ID = {broker_id};"),
    );
    substitute_client_and_count(&source, client_id, count)
}

fn substitute_client_and_count(source: &str, client_id: &str, count: u32) -> String {
    // A test prefix is `[a-zA-Z0-9._-]`, so it needs no escaping in a Java string.
    assert!(
        client_id.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c)),
        "client id {client_id}"
    );
    let source = substitute(
        source,
        "CLIENT_ID = \"mocked-client\";",
        &format!("CLIENT_ID = \"{client_id}\";"),
    );
    substitute(&source, "COUNT = 3;", &format!("COUNT = {count};"))
}

/// `source` with its one `placeholder` replaced.
fn substitute(source: &str, placeholder: &str, value: &str) -> String {
    assert_eq!(source.matches(placeholder).count(), 1, "the interceptor has one {placeholder}");
    source.replace(placeholder, value)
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
