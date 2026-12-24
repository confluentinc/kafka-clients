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

//! A Kafka cluster of the test server ([`super::kafka_test_server`]).
//!
//! The server runs each cluster as a Java `KafkaClusterTestKit` in its own JVM
//! process, so a cluster costs no process here: this is a handle holding what
//! the server said about it, and the calls that act on it.

use std::collections::BTreeSet;
use std::fmt::Display;
use std::sync::Mutex;
use std::time::Duration;

use multilanguage_test_server::kafka_test_server as proto;
use proto::SecurityProtocol;
use proto::kafka_cluster_service_client::KafkaClusterServiceClient;

use super::cluster_config::{ClusterConfig, Type};
use super::kafka_test_server::{self, KafkaTestServer};

/// The SASL user of every cluster, for PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512.
pub const SASL_USERNAME: &str = "admin";
/// The password of [`SASL_USERNAME`].
pub const SASL_PASSWORD: &str = "admin-secret";

/// How long [`KafkaCluster::wait_for_ready_brokers`] and
/// [`KafkaCluster::ensure_consistent_metadata`] wait.
const BROKER_READY_TIMEOUT: Duration = Duration::from_secs(60);

/// The `(major, minor)` Apache Kafka release of the brokers. Lets a test skip
/// itself at runtime on a broker that predates a config it needs.
pub fn broker_release() -> (u32, u32) {
    kafka_test_server::kafka_release()
}

/// A running cluster. [`destroy`](Self::destroy) or
/// [`destroy_blocking`](Self::destroy_blocking) stops it; one that is only
/// dropped runs until the test server exits, with the test process.
pub struct KafkaCluster {
    /// The server's id of this cluster.
    id: String,
    config: ClusterConfig,
    cluster: proto::Cluster,
    bootstrap_servers: String,
    ssl_bootstrap_servers: String,
    sasl_plaintext_bootstrap_servers: String,
    sasl_ssl_bootstrap_servers: String,
    bootstrap_controllers: String,
    /// The brokers stopped by [`shutdown_broker`](Self::shutdown_broker).
    shutdown_brokers: Mutex<BTreeSet<i32>>,
}

impl KafkaCluster {
    /// Starts a cluster and returns once every broker is ready.
    ///
    /// # Panics
    ///
    /// When the cluster does not start.
    pub async fn start_with_config(config: &ClusterConfig) -> Self {
        let request = proto::CreateClusterRequest {
            brokers: config.brokers.into(),
            controllers: config.controllers.into(),
            combined: config.cluster_type == Type::CoKraft,
            disks_per_broker: config.disks_per_broker.into(),
            server_properties: config.server_properties.clone().into_iter().collect(),
            oauth: config.oauth,
        };
        let cluster = KafkaTestServer::get()
            .call(|channel| async move { KafkaClusterServiceClient::new(channel).create_cluster(request).await })
            .await
            .unwrap_or_else(|e| panic!("could not start a cluster with {config:?}: {e}"));
        let controllers: Vec<String> = cluster.controllers.iter().map(|c| format!("{}:{}", c.host, c.port)).collect();
        Self {
            id: cluster.id.clone(),
            config: config.clone(),
            bootstrap_servers: join_listeners(&cluster, SecurityProtocol::Plaintext),
            ssl_bootstrap_servers: join_listeners(&cluster, SecurityProtocol::Ssl),
            sasl_plaintext_bootstrap_servers: join_listeners(&cluster, SecurityProtocol::SaslPlaintext),
            sasl_ssl_bootstrap_servers: join_listeners(&cluster, SecurityProtocol::SaslSsl),
            bootstrap_controllers: controllers.join(","),
            cluster,
            shutdown_brokers: Mutex::new(BTreeSet::new()),
        }
    }

    /// Stops the cluster and deletes its data.
    pub async fn destroy(&self) {
        let request = proto::DestroyClusterRequest { id: self.id.clone() };
        let result = KafkaTestServer::get()
            .call(|channel| async move { KafkaClusterServiceClient::new(channel).destroy_cluster(request).await })
            .await;
        self.report_destroyed(result.err());
    }

    /// As [`destroy`](Self::destroy), blocking the thread: for a `Drop`.
    pub fn destroy_blocking(&self) {
        let request = proto::DestroyClusterRequest { id: self.id.clone() };
        let result = KafkaTestServer::get().call_blocking(|channel| async move {
            KafkaClusterServiceClient::new(channel).destroy_cluster(request).await
        });
        self.report_destroyed(result.err());
    }

    /// A cluster that could not be stopped is reported, not a failure of the
    /// test that used it: the server's exit removes it.
    fn report_destroyed(&self, error: Option<String>) {
        if let Some(e) = error {
            eprintln!("could not destroy cluster {}: {e}", self.id);
        }
    }

    /// The PLAINTEXT addresses of all brokers, comma-separated.
    pub fn bootstrap_servers(&self) -> &str {
        &self.bootstrap_servers
    }

    /// The SSL addresses of all brokers, comma-separated.
    pub fn ssl_bootstrap_servers(&self) -> &str {
        &self.ssl_bootstrap_servers
    }

    /// The SASL_PLAINTEXT addresses of all brokers, comma-separated.
    pub fn sasl_plaintext_bootstrap_servers(&self) -> &str {
        &self.sasl_plaintext_bootstrap_servers
    }

    /// The SASL_SSL addresses of all brokers, comma-separated.
    pub fn sasl_ssl_bootstrap_servers(&self) -> &str {
        &self.sasl_ssl_bootstrap_servers
    }

    /// The addresses of all controllers, comma-separated, over PLAINTEXT.
    pub fn bootstrap_controllers(&self) -> &str {
        &self.bootstrap_controllers
    }

    /// The Kafka cluster id.
    pub fn cluster_id(&self) -> &str {
        &self.cluster.cluster_id
    }

    /// The CA certificate that signed the brokers' certificates, in PEM form.
    pub fn ca_cert_pem(&self) -> &str {
        &self.cluster.ca_certificate_pem
    }

    /// The configuration the cluster was started with.
    pub fn config(&self) -> &ClusterConfig {
        &self.config
    }

    /// The ids of all brokers, stopped ones included.
    pub fn broker_ids(&self) -> BTreeSet<i32> {
        self.cluster.brokers.iter().map(|broker| broker.node_id).collect()
    }

    /// The ids of the brokers that [`shutdown_broker`](Self::shutdown_broker)
    /// did not stop.
    pub fn alive_broker_ids(&self) -> BTreeSet<i32> {
        let shutdown = self.shutdown_brokers.lock().unwrap();
        self.broker_ids().difference(&shutdown).copied().collect()
    }

    /// The ids of all controllers.
    pub fn controller_ids(&self) -> BTreeSet<i32> {
        self.cluster.controllers.iter().map(|controller| controller.node_id).collect()
    }

    /// The PLAINTEXT port of each broker, in broker id order — Java
    /// `ClusterInstance.brokerBoundPorts()`.
    pub fn broker_bound_ports(&self) -> Vec<u16> {
        self.cluster
            .brokers
            .iter()
            .map(|broker| {
                let port = listener(broker, SecurityProtocol::Plaintext).port;
                u16::try_from(port).expect("a port number")
            })
            .collect()
    }

    /// The PLAINTEXT address of one broker.
    ///
    /// # Panics
    ///
    /// When the cluster has no broker `broker_id`.
    pub fn broker_bootstrap_servers(&self, broker_id: i32) -> String {
        let broker = self
            .cluster
            .brokers
            .iter()
            .find(|broker| broker.node_id == broker_id)
            .unwrap_or_else(|| panic!("Unknown brokerId {broker_id}"));
        address(listener(broker, SecurityProtocol::Plaintext))
    }

    /// Stops one broker cleanly — Java `ClusterInstance.shutdownBroker(int)`.
    ///
    /// # Panics
    ///
    /// When the cluster is not a dedicated [`Type::Kraft`] one, or the broker
    /// is unknown or already stopped.
    pub async fn shutdown_broker(&self, broker_id: i32) {
        self.assert_lifecycle_allowed("shutdown_broker");
        let request = self.broker_request(broker_id);
        self.call_server(format_args!("shut down broker {broker_id}"), |channel| async move {
            KafkaClusterServiceClient::new(channel).shutdown_broker(request).await
        })
        .await;
        self.shutdown_brokers.lock().unwrap().insert(broker_id);
    }

    /// Starts a stopped broker again, on the same addresses — Java
    /// `ClusterInstance.startBroker(int)`.
    ///
    /// # Panics
    ///
    /// When the cluster is not a dedicated [`Type::Kraft`] one, or the broker
    /// is unknown or running.
    pub async fn start_broker(&self, broker_id: i32) {
        self.assert_lifecycle_allowed("start_broker");
        let request = self.broker_request(broker_id);
        self.call_server(format_args!("start broker {broker_id}"), |channel| async move {
            KafkaClusterServiceClient::new(channel).start_broker(request).await
        })
        .await;
        self.shutdown_brokers.lock().unwrap().remove(&broker_id);
    }

    /// Waits until every running broker sees exactly the running ones as alive
    /// — Java `ClusterInstance.waitForReadyBrokers()`.
    ///
    /// # Panics
    ///
    /// When that takes more than a minute.
    pub async fn wait_for_ready_brokers(&self) {
        let request = proto::WaitForReadyBrokersRequest {
            id: self.id.clone(),
            timeout_ms: i64::try_from(BROKER_READY_TIMEOUT.as_millis()).expect("a timeout in i64 ms"),
        };
        self.call_server("wait for the brokers", |channel| async move {
            KafkaClusterServiceClient::new(channel).wait_for_ready_brokers(request).await
        })
        .await;
    }

    /// Waits until every running broker has applied the metadata the
    /// controllers have now, so that it knows, for example, a SCRAM user
    /// created before this call — Java
    /// `ClusterInstance.ensureConsistentMetadata()`.
    ///
    /// # Panics
    ///
    /// When that takes more than a minute.
    pub async fn ensure_consistent_metadata(&self) {
        let request = proto::EnsureConsistentMetadataRequest {
            id: self.id.clone(),
            timeout_ms: i64::try_from(BROKER_READY_TIMEOUT.as_millis()).expect("a timeout in i64 ms"),
        };
        self.call_server("wait for the metadata", |channel| async move {
            KafkaClusterServiceClient::new(channel)
                .ensure_consistent_metadata(request)
                .await
        })
        .await;
    }

    async fn call_server<T, F>(&self, what: impl Display, call: impl FnOnce(tonic::transport::Channel) -> F) -> T
    where
        T: Send + 'static,
        F: Future<Output = Result<tonic::Response<T>, tonic::Status>> + Send + 'static,
    {
        KafkaTestServer::get()
            .call(call)
            .await
            .unwrap_or_else(|e| panic!("could not {what} of cluster {}: {e}", self.id))
    }

    fn broker_request(&self, node_id: i32) -> proto::BrokerRequest {
        proto::BrokerRequest { id: self.id.clone(), node_id }
    }

    /// A pooled cluster is shared: stopping one of its brokers would break the
    /// other tests using it.
    fn assert_lifecycle_allowed(&self, method: &str) {
        assert!(
            self.config.dedicated && self.config.cluster_type == Type::Kraft,
            "{method}: broker lifecycle requires a dedicated cluster with separate controllers (ClusterConfig::kraft_dedicated)"
        );
    }
}

fn listener(broker: &proto::Broker, protocol: SecurityProtocol) -> &proto::Listener {
    broker
        .listeners
        .iter()
        .find(|listener| listener.protocol() == protocol)
        .unwrap_or_else(|| panic!("broker {} has no {} listener", broker.node_id, protocol.as_str_name()))
}

fn address(listener: &proto::Listener) -> String {
    format!("{}:{}", listener.host, listener.port)
}

fn join_listeners(cluster: &proto::Cluster, protocol: SecurityProtocol) -> String {
    let addresses: Vec<String> = cluster
        .brokers
        .iter()
        .map(|broker| address(listener(broker, protocol)))
        .collect();
    addresses.join(",")
}
