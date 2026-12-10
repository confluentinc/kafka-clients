// Copyright 2025 Confluent Inc.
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

//! Kafka cluster container wrapper for integration tests.
//!
//! Wraps one or more testcontainers Kafka containers on a shared Docker
//! network. Each broker exposes all four security protocols: PLAINTEXT,
//! SSL, SASL_PLAINTEXT, and SASL_SSL, each on a host-mapped listener and on a
//! container-network twin (CONTAINER, CTLSONLY, CSASLPLAIN, CSASLTLS) that the
//! multilanguage gRPC backends reach by container name. A combined node also
//! has two extra PLAINTEXT controller listeners for `bootstrap.controllers`
//! clients, CONTROLLERHOST on the host and CONTROLLERCONTAINER on the container
//! network; the quorum keeps using CONTROLLER.
//!
//! Created by [`super::cluster_pool`], shared across tests with the same
//! [`super::cluster_config::ClusterConfig`] — or, for a
//! [`ClusterConfig::dedicated`] config, started privately by
//! [`super::test_context::TestContext`] and removed when the test ends.
//!
//! # Topologies and broker lifecycle (Java `ClusterInstance`)
//!
//! [`KafkaCluster`] plays the role of Java's
//! `org.apache.kafka.common.test.ClusterInstance`
//! (`test-common-runtime/.../ClusterInstance.java`), with one container per
//! KRaft node instead of one in-JVM `BrokerServer`/`ControllerServer`:
//!
//! | Java `ClusterInstance`      | Rust `KafkaCluster`                  |
//! |-----------------------------|--------------------------------------|
//! | `type()`                    | [`KafkaCluster::cluster_type`]       |
//! | `brokerIds()`               | [`KafkaCluster::broker_ids`]         |
//! | `aliveBrokers().keySet()`   | [`KafkaCluster::alive_broker_ids`]   |
//! | `controllerIds()`           | [`KafkaCluster::controller_ids`]     |
//! | `brokerBoundPorts()`        | [`KafkaCluster::broker_bound_ports`] |
//! | `shutdownBroker(id)`        | [`KafkaCluster::shutdown_broker`]    |
//! | `startBroker(id)`           | [`KafkaCluster::start_broker`]       |
//! | `waitForReadyBrokers()`     | [`KafkaCluster::wait_for_ready_brokers`] |
//!
//! [`Type::CoKraft`] (Java `CO_KRAFT`, the pooled default) runs every node as
//! `broker,controller`. [`Type::Kraft`] (Java `KRAFT`, Java's default for
//! `@ClusterTest`) runs `controllers` controller-only containers plus
//! broker-only containers, with Java's `TestKitNodes` ids (brokers from 0,
//! controllers from 3000), so stopping brokers never touches the quorum.
//!
//! **Restart fidelity.** `shutdown_broker` / `start_broker` `docker stop` and
//! `docker start` the *same* held `ContainerAsync`, so a restarted broker keeps:
//!   - its node id and `advertised.listeners` (same environment);
//!   - its host ports — each advertised client port is bound by an
//!     in-process `BrokerProxy` forwarding to a pre-reserved backend host port
//!     pinned with `with_mapped_port` (which Docker re-binds on start); the
//!     proxy keeps the advertised ports bound while the broker is down, so
//!     bootstrap strings handed out earlier stay valid. Stopping the proxy with
//!     the container closes every client connection and resets new ones, so
//!     clients fail at once as with a shut-down in-JVM broker (see
//!     [`KafkaCluster::shutdown_broker`]);
//!   - its data — the log directory lives in the container's writable layer,
//!     which survives a stop. The image's start-up script re-runs the storage
//!     format on every start but tolerates "already formatted", and
//!     [`CLUSTER_ID`] is fixed, so nothing is reformatted;
//!   - its MockInjector host port ([`KafkaCluster::mock_injector`]), pinned
//!     with `with_mapped_port` like the backend ports. Not its MockInjector
//!     registrations: they live in the broker JVM, which a restart replaces,
//!     so a test that injects across a restart uploads again afterwards.
//!
//! **Deviations from Java.**
//!   - Lifecycle requires a [`ClusterConfig::dedicated`] [`Type::Kraft`]
//!     cluster. Java may stop the broker half of a `CO_KRAFT` node; a combined
//!     container cannot stop its broker without its controller. Pooled clusters
//!     are a Rust-only optimization and must never carry a stopped broker.
//!   - `start_broker` returns once the broker serves requests and is listed
//!     alive by `DescribeCluster` (Java's `startup()` returns once registered
//!     and unfenced), and `wait_for_ready_brokers` sends a `Metadata` request
//!     directly to each alive broker instead of reading metadata caches
//!     in-process, and expects the *alive* set rather than all brokers.
//!   - `CO_KRAFT` node ids stay 1-based (pre-existing; Java uses 0-based).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;

use super::cluster_config::{ClusterConfig, Type};
use super::mock_injector::{ClusterMockInjector, MockInjector};
use super::test_certs;

use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, CopyToContainer, Image, ImageExt};

/// Default Apache Kafka version of the integration-test brokers.
const DEFAULT_KAFKA_TAG: &str = "4.4.0";

/// Apache Kafka version of the integration-test brokers: the
/// `INTEGRATION_TEST_BROKER_TAG` environment variable (trimmed) when set and
/// non-empty, [`DEFAULT_KAFKA_TAG`] otherwise. Read once per test-binary
/// process, like `INTEGRATION_TEST_PROTOCOL`, so every cluster in a run uses the
/// same broker version — e.g. `INTEGRATION_TEST_BROKER_TAG=4.4.0-rc4` runs the
/// suite against another broker without a code change. It is the version of
/// the `apache/kafka` image that [`BROKER_IMAGE_NAME`] is built from, not the
/// tag of the image the harness runs ([`BROKER_IMAGE_TAG`]).
static KAFKA_TAG: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| match std::env::var("INTEGRATION_TEST_BROKER_TAG") {
        Ok(tag) if !tag.trim().is_empty() => tag.trim().to_string(),
        _ => DEFAULT_KAFKA_TAG.to_string(),
    });

/// The broker image every integration-test node runs: `apache/kafka` with the
/// MockInjector javaagent (`tools/mockinjector`), built locally by
/// `make -C tools/mockinjector image`.
const BROKER_IMAGE_NAME: &str = "confluent-kafka-rust/kafka-mockinjector";

/// The tag of the locally built test images, `MULTILANG_IMAGE_TAG`, `dev` when
/// unset or empty: the broker image ([`BROKER_IMAGE_TAG`]) and the gRPC
/// backend images of the multilanguage harness (`backend_pool`). Set it per
/// worktree so concurrent sessions on one host do not overwrite each other's
/// images.
pub fn multilang_image_tag() -> String {
    std::env::var("MULTILANG_IMAGE_TAG")
        .ok()
        .filter(|tag| !tag.is_empty())
        .unwrap_or_else(|| "dev".to_string())
}

/// The tag of [`BROKER_IMAGE_NAME`] this run uses,
/// `<KAFKA_TAG>-<MULTILANG_IMAGE_TAG>` (e.g. `4.4.0-dev`), as
/// `tools/mockinjector/Makefile` tags it.
static BROKER_IMAGE_TAG: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| format!("{}-{}", *KAFKA_TAG, multilang_image_tag()));

/// The broker image reference, `<BROKER_IMAGE_NAME>:<BROKER_IMAGE_TAG>`.
fn broker_image() -> String {
    format!("{BROKER_IMAGE_NAME}:{}", *BROKER_IMAGE_TAG)
}

/// The command that builds [`broker_image`].
fn broker_image_build_command() -> String {
    format!(
        "INTEGRATION_TEST_BROKER_TAG={} MULTILANG_IMAGE_TAG={} make -C tools/mockinjector image",
        *KAFKA_TAG,
        multilang_image_tag()
    )
}

/// Whether `image` exists locally: `Err` carries `docker image inspect`'s
/// failure.
fn inspect_image(image: &str) -> Result<(), String> {
    match std::process::Command::new("docker")
        .args(["image", "inspect", "--format", "{{.Id}}", image])
        .output()
    {
        Ok(output) if output.status.success() => Ok(()),
        Ok(output) => Err(String::from_utf8_lossy(&output.stderr).trim().to_string()),
        Err(err) => Err(format!("could not run `docker image inspect`: {err}")),
    }
}

/// Whether [`broker_image`] exists locally, checked once per process.
static BROKER_IMAGE_PRESENT: std::sync::LazyLock<Result<(), String>> =
    std::sync::LazyLock::new(|| inspect_image(&broker_image()));

/// The panic message of [`ensure_broker_image`] for a missing `image`.
fn missing_broker_image_message(image: &str, err: &str, build_command: &str) -> String {
    format!(
        "The integration-test broker image {image} is not available locally ({err}).\n\
         Build it from the repository root with `{build_command}`."
    )
}

/// Panics unless the broker image exists locally. The image is built from
/// this repository and never published, so without the check testcontainers
/// would try to pull it from Docker Hub and fail with an unrelated-looking
/// error.
///
/// # Panics
///
/// Panics, naming the build command, when `docker image inspect` fails.
fn ensure_broker_image() {
    if let Err(err) = &*BROKER_IMAGE_PRESENT {
        panic!(
            "{}",
            missing_broker_image_message(&broker_image(), err, &broker_image_build_command())
        );
    }
}

/// The `(major, minor)` Apache Kafka release of the brokers this run uses
/// ([`KAFKA_TAG`]): `4.4.0-rc4` is `(4, 4)`. A component that does not parse
/// counts as 0. Lets a test skip itself at runtime on a broker that predates a
/// config it needs.
pub fn broker_release() -> (u32, u32) {
    let mut parts = KAFKA_TAG.split(['.', '-']).map(|part| part.parse::<u32>().unwrap_or(0));
    (parts.next().unwrap_or(0), parts.next().unwrap_or(0))
}

/// Container port for the PLAINTEXT listener.
const PLAINTEXT_PORT: ContainerPort = ContainerPort::Tcp(9092);
/// PLAINTEXT listener exposed only on the inter-broker network — used by
/// gRPC client containers in the multilanguage test harness so they can
/// reach the broker by container hostname rather than via the host loopback.
const CONTAINER_PORT_NUM: u16 = 9099;
/// SSL twin of the CONTAINER listener: reachable from sibling containers by
/// container hostname, so the multilanguage gRPC backends can connect over TLS
/// when the run selects the SSL protocol. Container-internal only (no host
/// mapping), like [`CONTAINER_PORT_NUM`].
const CONTAINER_SSL_PORT_NUM: u16 = 9100;
/// SASL_SSL twin of the CONTAINER listener: reachable from sibling containers by
/// container hostname, for the multilanguage gRPC backends when the run selects
/// the SASL_SSL protocol. Container-internal only (no host mapping).
const CONTAINER_SASL_SSL_PORT_NUM: u16 = 9101;
/// SASL_PLAINTEXT twin of the CONTAINER listener: reachable from sibling
/// containers by container hostname, for the multilanguage gRPC backends of the
/// tests Java runs on SASL_PLAINTEXT. Container-internal only (no host mapping).
const CONTAINER_SASL_PLAINTEXT_PORT_NUM: u16 = 9102;
/// Container port for the SASL_PLAINTEXT listener.
const SASL_PLAINTEXT_PORT: ContainerPort = ContainerPort::Tcp(9095);
/// Container port for the SSL listener.
const SSL_PORT: ContainerPort = ContainerPort::Tcp(9096);
/// Container port for the SASL_SSL listener.
const SASL_SSL_PORT: ContainerPort = ContainerPort::Tcp(9097);
/// Container port for the CONTROLLERHOST listener of a combined
/// (`broker,controller`) node: a second, PLAINTEXT controller listener,
/// advertised on the host loopback, that a `bootstrap.controllers` (KIP-919)
/// client on the host connects to. The quorum keeps using the first controller
/// listener, CONTROLLER, which is advertised by container name.
const CONTROLLER_HOST_PORT_NUM: u16 = 9098;
/// Container port for the CONTROLLERCONTAINER listener of a combined node: a
/// third PLAINTEXT controller listener, the container-network twin of
/// CONTROLLERHOST, advertised by container name, so a `bootstrap.controllers`
/// client inside a sibling container (a multilanguage gRPC backend) reaches
/// the controllers it learns from `DescribeCluster`. Container-internal only
/// (no host mapping). Listed last in `controller.listener.names`, so the quorum
/// keeps using CONTROLLER.
const CONTROLLER_CONTAINER_PORT_NUM: u16 = 9103;
/// [`CONTROLLER_HOST_PORT_NUM`] as a mapped container port.
const CONTROLLER_HOST_PORT: ContainerPort = ContainerPort::Tcp(CONTROLLER_HOST_PORT_NUM);
/// Container port of the MockInjector agent's gRPC server, which the broker
/// image starts in every node's Kafka JVM (`tools/mockinjector`, its default
/// port). Mapped to a pre-reserved host port on every node.
const MOCK_INJECTOR_PORT: ContainerPort = ContainerPort::Tcp(50051);
/// The line the agent prints on stdout once its gRPC server is serving.
const MOCK_INJECTOR_READY_MESSAGE: &str = "MockInjector gRPC server listening on port";

/// Path for the JAAS config file inside the container.
const JAAS_CONFIG_PATH: &str = "/opt/kafka/config/kafka_server_jaas.conf";
/// Directory for SSL certificates inside the container (a Docker volume).
const SECRETS_DIR: &str = "/etc/kafka/secrets";
/// Keystore filename inside SECRETS_DIR.
const SSL_KEYSTORE_FILENAME: &str = "broker-keystore.pem";
/// Truststore filename inside SECRETS_DIR.
const SSL_TRUSTSTORE_FILENAME: &str = "broker-truststore.pem";

/// Default SASL credentials for integration tests.
pub const SASL_USERNAME: &str = "admin";
/// Default SASL password for integration tests.
pub const SASL_PASSWORD: &str = "admin-secret";

/// Static cluster ID for KRaft. All brokers in the same cluster share this.
const CLUSTER_ID: &str = "5L6g3nShT-eMCtK--X86sw";

/// Bootstrap attempts for a retryable failure (`is_retryable_start_error`):
/// a lost reserve-then-bind port race, a broker that died during startup, or
/// a transient Docker API failure. Each attempt draws fresh ports, so the
/// all-collide probability drops fast.
const MAX_START_ATTEMPTS: u32 = 6;

/// Pause before bootstrap attempt `attempt + 1`: 1 s, 2 s, 4 s, … capped at
/// [`MAX_START_RETRY_BACKOFF`].
fn start_retry_backoff(attempt: u32) -> std::time::Duration {
    let secs = 1u64 << attempt.saturating_sub(1).min(4);
    std::time::Duration::from_secs(secs).min(MAX_START_RETRY_BACKOFF)
}

/// Upper bound of [`start_retry_backoff`].
const MAX_START_RETRY_BACKOFF: std::time::Duration = std::time::Duration::from_secs(8);

/// Deadline for a `docker` CLI call made while reaping a failed bootstrap
/// attempt, so a wedged daemon cannot hang cluster start forever.
const DOCKER_CLI_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Deadline for a broker container to report readiness. Comfortably above a
/// healthy KRaft quorum formation (seconds) but finite, so a container that
/// will never become ready fails the attempt instead of hanging the shared
/// [`super::cluster_pool`] `OnceCell` forever.
///
/// Kept short deliberately: a broker that cannot register with the quorum
/// spins here emitting ~10 log lines/second, and testcontainers retains all of
/// them for the error message (see [`truncate_container_error`]), so the
/// deadline bounds the failure log as well as the wait.
const CONTAINER_STARTUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);

/// Concurrent cluster bootstraps. Without a cap, libtest starts ~14 configs
/// in a burst and some brokers die under contention. macOS serializes to 1
/// (Colima's port layer makes the reserve-then-bind race far likelier);
/// Linux allows 2.
#[cfg(target_os = "macos")]
const MAX_CONCURRENT_BOOTSTRAPS: usize = 1;
#[cfg(not(target_os = "macos"))]
const MAX_CONCURRENT_BOOTSTRAPS: usize = 2;

static BOOTSTRAP_PERMITS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(MAX_CONCURRENT_BOOTSTRAPS);

/// Host-mapped ports for one broker's client-facing listeners.
struct BrokerPorts {
    plaintext: u16,
    ssl: u16,
    sasl_plaintext: u16,
    sasl_ssl: u16,
}

impl BrokerPorts {
    /// Reserve four free host ports for a broker ([`find_available_port`]).
    fn reserve() -> Self {
        Self {
            plaintext: find_available_port(),
            ssl: find_available_port(),
            sasl_plaintext: find_available_port(),
            sasl_ssl: find_available_port(),
        }
    }
}

/// `process.roles` of one KRaft node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProcessRoles {
    /// `broker,controller` — every node of a [`Type::CoKraft`] cluster.
    Combined,
    /// `broker` — a broker node of a [`Type::Kraft`] cluster.
    Broker,
    /// `controller` — a controller node of a [`Type::Kraft`] cluster.
    Controller,
}

impl ProcessRoles {
    fn as_str(self) -> &'static str {
        match self {
            Self::Combined => "broker,controller",
            Self::Broker => "broker",
            Self::Controller => "controller",
        }
    }

    fn is_broker(self) -> bool {
        self != Self::Controller
    }

    fn is_controller(self) -> bool {
        self != Self::Broker
    }
}

/// Everything needed to create one node's container.
struct NodeSpec {
    node_id: i32,
    roles: ProcessRoles,
    container_name: String,
    /// Host ports for the client listeners; `None` for a controller-only node.
    ports: Option<BrokerPorts>,
    /// Host ports Docker maps the client listeners to when a [`BrokerProxy`]
    /// fronts the broker (lifecycle-capable clusters only): `ports` are then
    /// bound by the proxy, which forwards to these.
    backend_ports: Option<BrokerPorts>,
    /// Host port of the CONTROLLERHOST listener ([`CONTROLLER_HOST_PORT_NUM`]);
    /// `Some` for a combined node only. A controller-only node cannot publish
    /// one: the image rejects `KAFKA_ADVERTISED_LISTENERS` on a controller.
    controller_host_port: Option<u16>,
    /// Host port mapped to the node's MockInjector gRPC server
    /// ([`MOCK_INJECTOR_PORT`]); every node has one.
    mock_injector_port: u16,
}

/// Java `TestKitDefaults.BROKER_ID_OFFSET`: first broker id of a [`Type::Kraft`] cluster.
const BROKER_ID_OFFSET: i32 = 0;
/// Java `TestKitDefaults.CONTROLLER_ID_OFFSET`: first controller id of a [`Type::Kraft`] cluster.
const CONTROLLER_ID_OFFSET: i32 = 3000;

/// The nodes of a cluster of `config`'s shape, brokers first.
///
/// [`Type::CoKraft`] keeps the harness's historical 1-based combined ids;
/// [`Type::Kraft`] numbers like Java's `TestKitNodes` (brokers from
/// [`BROKER_ID_OFFSET`], controllers from [`CONTROLLER_ID_OFFSET`]).
fn node_specs(config: &ClusterConfig, suffix: &str) -> Vec<NodeSpec> {
    let brokers = i32::from(config.brokers);
    let proxied = supports_lifecycle(config);
    match config.cluster_type {
        Type::CoKraft => (1..=brokers)
            .map(|id| NodeSpec {
                node_id: id,
                roles: ProcessRoles::Combined,
                container_name: format!("kafka-{id}-{suffix}"),
                ports: Some(BrokerPorts::reserve()),
                backend_ports: None,
                controller_host_port: Some(find_available_port()),
                mock_injector_port: find_available_port(),
            })
            .collect(),
        Type::Kraft => {
            assert!(config.controllers >= 1, "A KRAFT cluster must have at least 1 controller");
            let broker_nodes = (BROKER_ID_OFFSET..BROKER_ID_OFFSET + brokers).map(|id| NodeSpec {
                node_id: id,
                roles: ProcessRoles::Broker,
                container_name: format!("kafka-broker-{id}-{suffix}"),
                ports: Some(BrokerPorts::reserve()),
                backend_ports: proxied.then(BrokerPorts::reserve),
                controller_host_port: None,
                mock_injector_port: find_available_port(),
            });
            let controller_nodes =
                (CONTROLLER_ID_OFFSET..CONTROLLER_ID_OFFSET + i32::from(config.controllers)).map(|id| NodeSpec {
                    node_id: id,
                    roles: ProcessRoles::Controller,
                    container_name: format!("kafka-controller-{id}-{suffix}"),
                    ports: None,
                    backend_ports: None,
                    controller_host_port: None,
                    mock_injector_port: find_available_port(),
                });
            broker_nodes.chain(controller_nodes).collect()
        },
    }
}

/// In-process TCP forwarder fronting one broker of a lifecycle-capable
/// cluster: it binds the broker's advertised host ports and forwards each
/// connection to the host ports Docker maps the container's listeners to.
///
/// It exists so [`KafkaCluster::shutdown_broker`] can give clients the view
/// Java's in-JVM brokers give once shut down — every connection closed, new
/// ones failing at once — which Docker's own host-port forwarder does not
/// reliably do around a container stop (see `shutdown_broker`). Stopping the
/// proxy closes every forwarded connection and resets each new one; starting
/// it forwards again on the same ports, so bootstrap strings handed out
/// earlier stay valid.
///
/// The listeners stay bound from the first [`Self::start`] until the proxy is
/// dropped. Closing them on stop would free the ports while the broker is
/// down, and any other process, or the kernel picking the local port of an
/// outgoing connection, could take one before the restart rebinds it.
struct BrokerProxy {
    /// `(advertised host port, Docker-mapped backend host port)` per listener.
    routes: Vec<(u16, u16)>,
    /// The connections of the current start..stop period; `None` while
    /// stopped. The accept loops forward a connection while it is `Some` and
    /// reset it while it is `None`.
    run: std::sync::Arc<std::sync::Mutex<Option<ProxyRun>>>,
    /// Stops the accept loops, and so closes the listeners; `None` until the
    /// first start.
    listening: std::sync::Mutex<Option<tokio_util::sync::CancellationToken>>,
}

/// One start..stop period of a [`BrokerProxy`].
struct ProxyRun {
    cancel: tokio_util::sync::CancellationToken,
    /// Every connection task holds a clone of `alive`, so once the run's own
    /// sender is dropped `exited.recv()` yields `None` when all of them have
    /// exited.
    alive: tokio::sync::mpsc::Sender<()>,
    exited: tokio::sync::mpsc::Receiver<()>,
}

impl BrokerProxy {
    fn new(front: &BrokerPorts, backend: &BrokerPorts) -> Self {
        Self {
            routes: vec![
                (front.plaintext, backend.plaintext),
                (front.ssl, backend.ssl),
                (front.sasl_plaintext, backend.sasl_plaintext),
                (front.sasl_ssl, backend.sasl_ssl),
            ],
            run: std::sync::Arc::new(std::sync::Mutex::new(None)),
            listening: std::sync::Mutex::new(None),
        }
    }

    /// Starts forwarding, binding every advertised port on the first call. A
    /// bind failure is reported with "address already in use" wording, so a
    /// cluster start that lost a port race is retried
    /// (`is_port_allocation_error`).
    async fn start(&self) -> Result<(), String> {
        let mut listening = self.listening.lock().expect("broker proxy state poisoned");
        if listening.is_none() {
            // Bind every route before spawning, so a failure drops the ones
            // already bound.
            let mut listeners = Vec::with_capacity(self.routes.len());
            for &(front, backend) in &self.routes {
                let listener = std::net::TcpListener::bind(("127.0.0.1", front))
                    .and_then(|listener| {
                        listener.set_nonblocking(true)?;
                        tokio::net::TcpListener::from_std(listener)
                    })
                    .map_err(|err| {
                        format!("broker proxy failed to bind 127.0.0.1:{front} (address already in use?): {err}")
                    })?;
                listeners.push((listener, backend));
            }
            let closed = tokio_util::sync::CancellationToken::new();
            for (listener, backend) in listeners {
                tokio::spawn(Self::accept_loop(listener, backend, self.run.clone(), closed.clone()));
            }
            *listening = Some(closed);
        }
        drop(listening);
        let (alive, exited) = tokio::sync::mpsc::channel(1);
        let previous = self.run.lock().expect("broker proxy state poisoned").replace(ProxyRun {
            cancel: tokio_util::sync::CancellationToken::new(),
            alive,
            exited,
        });
        assert!(previous.is_none(), "broker proxy started twice");
        Ok(())
    }

    /// Closes every forwarded connection, returning once all of them are
    /// closed; from then on each new connection is reset.
    async fn stop(&self) {
        let run = self.run.lock().expect("broker proxy state poisoned").take();
        if let Some(ProxyRun { cancel, alive, mut exited }) = run {
            drop(alive);
            cancel.cancel();
            while exited.recv().await.is_some() {}
        }
    }

    async fn accept_loop(
        listener: tokio::net::TcpListener,
        backend: u16,
        run: std::sync::Arc<std::sync::Mutex<Option<ProxyRun>>>,
        closed: tokio_util::sync::CancellationToken,
    ) {
        loop {
            let accepted = tokio::select! {
                _ = closed.cancelled() => return,
                accepted = listener.accept() => accepted,
            };
            let Ok((mut client, _)) = accepted else {
                // Back off so a persistent accept error (e.g. fd exhaustion) cannot spin.
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                continue;
            };
            let current = run
                .lock()
                .expect("broker proxy state poisoned")
                .as_ref()
                .map(|run| (run.cancel.clone(), run.alive.clone()));
            let Some((cancel, alive)) = current else {
                // Stopped: reset the connection, so the client fails at once
                // as on a dead broker's port.
                let _ = client.set_zero_linger();
                continue;
            };
            tokio::spawn(async move {
                let _alive = alive;
                tokio::select! {
                    _ = cancel.cancelled() => {},
                    _ = async {
                        // A refused backend (container stopping) just closes
                        // the client connection, as a dead broker would.
                        if let Ok(mut server) = tokio::net::TcpStream::connect(("127.0.0.1", backend)).await {
                            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                        }
                    } => {},
                }
            });
        }
    }
}

impl Drop for BrokerProxy {
    /// Closes the listeners and every forwarded connection.
    fn drop(&mut self) {
        if let Some(closed) = self.listening.get_mut().ok().and_then(Option::take) {
            closed.cancel();
        }
        if let Some(run) = self.run.lock().ok().and_then(|mut run| run.take()) {
            run.cancel.cancel();
        }
    }
}

/// Every port handed out by [`find_available_port`] in this process.
///
/// The probe-then-bind approach has a TOCTOU window: the probe listener is
/// dropped (releasing the port) before Docker binds it, so the same port can
/// be handed to a second caller in between. With a single cluster that window
/// is negligible, but `tests/integration/main.rs` is one binary running ~14
/// distinct [`ClusterConfig`]s, and libtest bootstraps several concurrently —
/// four live clusters is 32 reservations, all released before use. Collisions
/// were observed in practice (one broker stuck in `Created` with
/// `Bind for 0.0.0.0:<port> failed: port is already allocated`).
///
/// This registry closes the in-process half of the race: a port is never
/// handed out twice. Ports are never returned — a cluster lives until the
/// process exits, and a port that failed to bind is one we specifically must
/// not retry.
///
/// `BTreeSet` (not `HashSet`) so the `static` can be `const`-constructed.
static RESERVED_PORTS: std::sync::Mutex<std::collections::BTreeSet<u16>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

/// Host ports [`find_available_port`] hands out: below the ephemeral range of
/// every platform the suite runs on (Linux 32768–60999, macOS 49152–65535).
///
/// An ephemeral port is also the local port the kernel gives an outgoing
/// connection, so a port drawn from that range can be taken by any connection
/// opened between the probe and Docker's bind. On macOS CI that bind happens
/// inside Colima's Linux VM, where every forwarded client connection opens one
/// such connection and the host probe cannot see any of them: a whole
/// six-attempt bootstrap was observed failing with
/// `failed to bind host port 0.0.0.0:<port>/tcp: address already in use`.
/// Outside the ephemeral range a port is taken only by an explicit bind.
const HOST_PORT_RANGE: std::ops::Range<u16> = 20000..32768;

/// Finds a free TCP port in [`HOST_PORT_RANGE`], skipping any port already
/// handed out in this process (see [`RESERVED_PORTS`]).
///
/// The scan starts at a random offset so concurrent test processes do not
/// probe the same ports in the same order. A port counts as free only when it
/// binds on both `0.0.0.0` (Docker publishes mapped ports on all interfaces)
/// and `127.0.0.1` (on macOS, `SO_REUSEADDR` lets the wildcard bind succeed
/// past a loopback-only listener).
///
/// The cross-process half of the race (another `cargo test`, or Docker's own
/// allocations) is not detectable here — [`KafkaCluster::start_with_config`]
/// handles that by retrying with fresh ports.
fn find_available_port() -> u16 {
    let mut reserved = RESERVED_PORTS.lock().expect("reserved-port registry poisoned");
    let range_len = HOST_PORT_RANGE.end - HOST_PORT_RANGE.start;
    let offset = rand::random_range(0..range_len);
    for step in 0..range_len {
        let port = HOST_PORT_RANGE.start + (offset + step) % range_len;
        if reserved.contains(&port) {
            continue;
        }
        // One probe at a time: the closure drops each listener before the
        // next bind, which our own wildcard listener would otherwise block.
        let binds = |host: &str| std::net::TcpListener::bind((host, port)).is_ok();
        if binds("0.0.0.0") && binds("127.0.0.1") {
            reserved.insert(port);
            return port;
        }
    }
    panic!("No free host port in {HOST_PORT_RANGE:?}");
}

/// Bytes kept from the head of a container-start error — enough for the error
/// kind (`container is not ready: failed to wait for container log: End of
/// stream reached before finding message: …`).
const CONTAINER_ERROR_HEAD_LEN: usize = 300;
/// Bytes kept from the tail of a container-start error — the log lines
/// immediately before the stream ended, which say why it ended.
const CONTAINER_ERROR_TAIL_LEN: usize = 1_700;

/// Maximum number of `ERROR`/`FATAL` lines rescued from the elided middle.
const MAX_RESCUED_ERROR_LINES: usize = 8;
/// Maximum length of a single rescued line.
const MAX_RESCUED_LINE_LEN: usize = 240;

/// Largest index `<= max` in `s` that is a UTF-8 char boundary.
fn floor_char_boundary(s: &str, max: usize) -> usize {
    let mut i = max.min(s.len());
    while i > 0 && !s.is_char_boundary(i) {
        i -= 1;
    }
    i
}

/// Smallest index `>= min` in `s` that is a UTF-8 char boundary.
fn ceil_char_boundary(s: &str, min: usize) -> usize {
    let mut i = min.min(s.len());
    while i < s.len() && !s.is_char_boundary(i) {
        i += 1;
    }
    i
}

/// Trims the middle out of a container-start error, rescuing the fatal lines.
///
/// testcontainers' `WaitLogError::EndOfStream` embeds **every** captured log
/// line in its `Display` ("Contains all the lines that were read for debugging
/// purposes" — `testcontainers::core::logs`). A broker that spins until
/// [`CONTAINER_STARTUP_TIMEOUT`] emits a `MetadataLoader` line every ~100 ms,
/// so the error reaches hundreds of kilobytes and buries the actual test
/// output.
///
/// A head+tail cut alone is not enough here. Kafka's startup-failure shape is
/// one fatal `ERROR` followed by hundreds of orderly-shutdown `INFO` lines, so
/// the signal sits *before* the noise: the retained tail shows only the clean
/// shutdown, and the cause ends up in the elided middle. Observed for real —
/// `ERROR [BrokerLifecycleManager] Shutting down because we were unable to
/// register with the controller quorum` was dropped while the surrounding
/// `closed event queue` chatter was kept.
///
/// So: keep head and tail, and additionally rescue up to
/// [`MAX_RESCUED_ERROR_LINES`] distinct `ERROR`/`FATAL` lines from between
/// them.
fn truncate_container_error(err: &str) -> String {
    if err.len() <= CONTAINER_ERROR_HEAD_LEN + CONTAINER_ERROR_TAIL_LEN {
        return err.to_string();
    }
    let head_end = floor_char_boundary(err, CONTAINER_ERROR_HEAD_LEN);
    let tail_start = ceil_char_boundary(err, err.len() - CONTAINER_ERROR_TAIL_LEN);
    let middle = &err[head_end..tail_start];

    // testcontainers `Debug`-formats the captured log, so entries are
    // separated by the two-character escape `\n`, not by real newlines.
    let mut rescued: Vec<&str> = Vec::new();
    for line in middle.split("\\n") {
        if !line.contains("ERROR") && !line.contains("FATAL") {
            continue;
        }
        let line = line.trim_start_matches(['"', ',', ' ']);
        let line = &line[..floor_char_boundary(line, MAX_RESCUED_LINE_LEN)];
        if !line.is_empty() && !rescued.contains(&line) {
            rescued.push(line);
        }
        if rescued.len() == MAX_RESCUED_ERROR_LINES {
            break;
        }
    }

    let mut out = String::with_capacity(CONTAINER_ERROR_HEAD_LEN + CONTAINER_ERROR_TAIL_LEN + 1024);
    out.push_str(&err[..head_end]);
    let elided = middle.len();
    if rescued.is_empty() {
        let _ = write!(out, "\n  … [{elided} bytes of container log elided] …\n");
    } else {
        let _ = write!(
            out,
            "\n  … [{elided} bytes of container log elided; {} ERROR/FATAL line(s) retained] …\n",
            rescued.len()
        );
        for line in &rescued {
            let _ = writeln!(out, "  {line}");
        }
        out.push_str("  …\n");
    }
    out.push_str(&err[tail_start..]);
    out
}

/// Whether `config` builds a cluster that supports broker lifecycle
/// ([`KafkaCluster::shutdown_broker`] / [`KafkaCluster::start_broker`]).
fn supports_lifecycle(config: &ClusterConfig) -> bool {
    config.dedicated && config.cluster_type == Type::Kraft
}

/// `true` when a container start failed because the host port we reserved was
/// claimed by something else before Docker could bind it — a failure that a
/// retry with fresh ports can fix.
///
/// Docker reports this as `port is already allocated` on Linux, and as
/// `address already in use` on Colima (macOS CI).
fn is_port_allocation_error(err: &str) -> bool {
    err.contains("port is already allocated") || err.contains("address already in use")
}

/// A broker container that came up but exited during startup — most commonly
/// "unable to register with the controller quorum" on a loaded CI runner,
/// which surfaces as the wait-for-log hitting end of stream. Transient by
/// nature (a fresh container on the same ports normally succeeds), so it is
/// worth spending a bounded retry on, unlike the subnet-exhaustion class the
/// no-retry rule below protects against.
fn is_transient_broker_startup_error(err: &str) -> bool {
    err.contains("End of stream reached before finding message")
        || err.contains("unable to register with the controller quorum")
}

/// Docker's default address pool is exhausted. Never retried: every attempt
/// creates a fresh network, so a retry only burns more subnets (see
/// [`KafkaCluster::start_with_config`]).
fn is_address_pool_exhausted_error(err: &str) -> bool {
    err.contains("all predefined address pools have been fully subnetted")
}

/// The Docker daemon or its API failed transiently — the request never got a
/// meaningful answer, so the same request on a fresh attempt normally
/// succeeds. Seen on Docker Desktop for macOS when the VM is busy, e.g.
/// `failed to list networks: Timeout error` while testcontainers checks
/// whether the attempt's network exists.
///
/// Matches the wording of the error types that reach us: bollard's
/// `RequestTimeoutError` ("Timeout error"), its transport errors
/// ("Error in the hyper legacy client: …", covering a daemon connection that
/// was refused or reset), a daemon socket that briefly vanished ("Socket not
/// found"), and any 5xx `DockerResponseServerError` ("Docker responded with
/// status code 5xx"). A 5xx also carries deterministic failures, notably the
/// address-pool exhaustion, which is excluded by [`is_retryable_start_error`].
fn is_transient_docker_api_error(err: &str) -> bool {
    const TRANSPORT_MARKERS: [&str; 7] = [
        "Timeout error",
        ": Timeout",
        "Error in the hyper legacy client",
        "Socket not found",
        "onnection refused",
        "onnection reset",
        "roken pipe",
    ];
    if TRANSPORT_MARKERS.iter().any(|marker| err.contains(marker)) {
        return true;
    }
    const STATUS_PREFIX: &str = "Docker responded with status code ";
    err.match_indices(STATUS_PREFIX).any(|(at, _)| {
        err[at + STATUS_PREFIX.len()..]
            .split(|c: char| !c.is_ascii_digit())
            .next()
            .and_then(|code| code.parse::<u16>().ok())
            .is_some_and(|code| (500..600).contains(&code))
    })
}

/// Whether a failed bootstrap attempt is worth another one: a lost port race,
/// a broker that died during startup, or a transient Docker API failure — but
/// never an exhausted address pool, whatever else the error says.
fn is_retryable_start_error(err: &str) -> bool {
    !is_address_pool_exhausted_error(err)
        && (is_port_allocation_error(err)
            || is_transient_broker_startup_error(err)
            || is_transient_docker_api_error(err))
}

/// Kafka image configured for one broker in a KRaft cluster.
///
/// Uses the standard `apache/kafka` Docker image entrypoint and its
/// `/etc/kafka/docker/run` startup flow. Configuration is done entirely
/// through environment variables — `KafkaDockerWrapper` converts every
/// `KAFKA_*` env var into a `server.properties` entry.
///
/// The Docker image's `/etc/kafka/docker/configure` script has an SSL
/// check that triggers when `KAFKA_ADVERTISED_LISTENERS` contains the
/// literal string `SSL://`. This check enforces Confluent-style
/// credential files that set keystore passwords, which Kafka rejects
/// for PEM format. We bypass it by using **custom listener names**
/// (`TLSONLY`, `SASLTLS`) that don't contain `SSL://`, and mapping
/// them to the real protocols via `listener.security.protocol.map`.
///
/// Runs [`BROKER_IMAGE_NAME`], the JVM-based `apache/kafka` image (not the
/// native one, because SASL requires the full JVM runtime) with the
/// MockInjector agent, which the image wires through `JAVA_TOOL_OPTIONS`, so
/// the `KAFKA_OPTS` set here for JAAS does not displace it.
#[derive(Debug, Clone)]
struct KafkaAllProtocols {
    env_vars: HashMap<String, String>,
    copy_to_sources: Vec<CopyToContainer>,
}

impl KafkaAllProtocols {
    /// Create the image for one node in a cluster.
    ///
    /// - `node`: this node's id, `process.roles`, container name and — for any
    ///   node with the broker role — its pre-reserved host ports
    /// - `voters`: the `controller.quorum.voters` value shared by every node
    /// - `num_brokers`: number of broker-role nodes in the cluster
    /// - `certs`: shared SSL certificates (CA + broker cert with all broker
    ///   container hostnames in SANs)
    fn new(node: &NodeSpec, voters: &str, num_brokers: u16, certs: &test_certs::TestCertificates) -> Self {
        let mut env_vars = HashMap::new();

        // KRaft configuration
        env_vars.insert("CLUSTER_ID".into(), CLUSTER_ID.into());
        // Cap the JVM heap. The `apache/kafka` image defaults to roughly 1 GB
        // per broker, and the suite keeps around `TARGET_LIVE_CLUSTERS`
        // clusters resident at once — a target, not a ceiling, which is why
        // this per-broker bound matters: it is the only *hard* limit on total
        // residency. Measured on a 15 GB host: 24 brokers held 7.1 GiB
        // and drove free memory to ~1.2 GB, at which point brokers could not
        // answer each other's Raft vote requests in time and self-terminated
        // with "unable to register with the controller quorum".
        //
        // Integration-test clusters carry a handful of small topics, so 512 MB
        // is ample. `-Xms256m` keeps the initial commit low so idle brokers
        // cost less than active ones.
        env_vars.insert("KAFKA_HEAP_OPTS".into(), "-Xmx512m -Xms256m".into());
        env_vars.insert("KAFKA_NODE_ID".into(), node.node_id.to_string());
        env_vars.insert("KAFKA_PROCESS_ROLES".into(), node.roles.as_str().into());
        env_vars.insert("KAFKA_CONTROLLER_LISTENER_NAMES".into(), "CONTROLLER".into());
        env_vars.insert("KAFKA_CONTROLLER_QUORUM_VOTERS".into(), voters.into());

        let Some(ports) = node.ports.as_ref() else {
            // Controller-only node (Java `Type.KRAFT`): just the CONTROLLER
            // listener. The image's `configure` script rejects
            // `KAFKA_ADVERTISED_LISTENERS` on a controller, so none is set.
            env_vars.insert("KAFKA_LISTENERS".into(), "CONTROLLER://0.0.0.0:9094".into());
            env_vars.insert("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP".into(), "CONTROLLER:PLAINTEXT".into());
            return Self { env_vars, copy_to_sources: Vec::new() };
        };
        let this_container = &node.container_name;
        env_vars.insert("KAFKA_INTER_BROKER_LISTENER_NAME".into(), "BROKER".into());
        env_vars.insert("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR".into(), num_brokers.min(3).to_string());
        // Disable time-based retention. Tests produce records with timestamp 0
        // (1970), as Java's do, so under the default 7-day `log.retention.ms`
        // every such segment is already expired. The broker's retention check
        // runs 30 s after startup and then every 300 s; Java's per-test fresh
        // clusters finish before the first check, but pooled clusters here live
        // for minutes, so the check deleted records mid-test (e.g.
        // `ListOffsets EARLIEST` returned 50 in `test_async_consumer_seek`).
        // Set on every broker-role node, combined nodes included; a
        // `server_properties` override from a `ClusterConfig` still wins.
        env_vars.insert("KAFKA_LOG_RETENTION_MS".into(), "-1".into());

        // Listeners — custom names avoid the configure script's SSL check.
        //
        // The check triggers on "SSL://" in KAFKA_ADVERTISED_LISTENERS.
        // Using TLSONLY (for SSL) and SASLTLS (for SASL_SSL) avoids the
        // substring match. listener.security.protocol.map maps them to
        // the actual protocols. The CONTAINER family (CONTAINER / CTLSONLY /
        // CSASLTLS / CSASLPLAIN) is the container-internal counterpart of the
        // four client-facing protocols, advertised by container hostname so the
        // multilanguage gRPC backends can reach the broker over PLAINTEXT, SSL,
        // SASL_SSL or SASL_PLAINTEXT — the container names likewise avoid the
        // "SSL://" match.
        // A broker-only node (Java `Type.KRAFT`) has no CONTROLLER listener; it
        // still maps the CONTROLLER listener name below because
        // `controller.listener.names` is how it reaches the quorum.
        let controller_listener = if node.roles == ProcessRoles::Combined {
            ",CONTROLLER://0.0.0.0:9094"
        } else {
            ""
        };
        // A combined node also gets the CONTROLLERHOST listener, a second
        // controller listener advertised on the host loopback for
        // `bootstrap.controllers` clients (see [`CONTROLLER_HOST_PORT_NUM`]).
        // It is listed second in `controller.listener.names`, so the quorum and
        // the brokers keep using CONTROLLER: Raft resolves a voter's address by
        // the first controller listener name, and a controller answers
        // `DescribeCluster` with the endpoints of the listener the request came
        // in on.
        //
        // It also gets CONTROLLERCONTAINER, the container-network twin of
        // CONTROLLERHOST (see [`CONTROLLER_CONTAINER_PORT_NUM`]), listed third:
        // a containerized `bootstrap.controllers` client bootstraps there and is
        // answered with the endpoints of that same listener, which it can reach.
        let (controller_host_listener, advertised_controller_host_listener, controller_host_protocol) =
            match node.controller_host_port {
                Some(port) => {
                    env_vars.insert(
                        "KAFKA_CONTROLLER_LISTENER_NAMES".into(),
                        "CONTROLLER,CONTROLLERHOST,CONTROLLERCONTAINER".into(),
                    );
                    (
                        format!(
                            ",CONTROLLERHOST://0.0.0.0:{CONTROLLER_HOST_PORT_NUM},\
                             CONTROLLERCONTAINER://0.0.0.0:{CONTROLLER_CONTAINER_PORT_NUM}"
                        ),
                        format!(
                            ",CONTROLLERHOST://127.0.0.1:{port},\
                             CONTROLLERCONTAINER://{this_container}:{CONTROLLER_CONTAINER_PORT_NUM}"
                        ),
                        ",CONTROLLERHOST:PLAINTEXT,CONTROLLERCONTAINER:PLAINTEXT",
                    )
                },
                None => (String::new(), String::new(), ""),
            };
        env_vars.insert(
            "KAFKA_LISTENERS".into(),
            format!(
                "PLAINTEXT://0.0.0.0:9092,TLSONLY://0.0.0.0:9096,SASLPLAIN://0.0.0.0:9095,\
                 SASLTLS://0.0.0.0:9097,BROKER://0.0.0.0:9093{controller_listener}{controller_host_listener},\
                 CONTAINER://0.0.0.0:{CONTAINER_PORT_NUM},CTLSONLY://0.0.0.0:{CONTAINER_SSL_PORT_NUM},\
                 CSASLTLS://0.0.0.0:{CONTAINER_SASL_SSL_PORT_NUM},\
                 CSASLPLAIN://0.0.0.0:{CONTAINER_SASL_PLAINTEXT_PORT_NUM}"
            ),
        );

        // Advertised listeners use pre-reserved host ports for client
        // listeners (so metadata responses contain correct reachable
        // addresses) and the Docker network container name for the
        // inter-broker listener and the CONTAINER-family listeners used by the
        // multilanguage gRPC client containers.
        env_vars.insert(
            "KAFKA_ADVERTISED_LISTENERS".into(),
            format!(
                "PLAINTEXT://127.0.0.1:{},TLSONLY://127.0.0.1:{},SASLPLAIN://127.0.0.1:{},\
                 SASLTLS://127.0.0.1:{},BROKER://{}:9093,\
                 CONTAINER://{}:{CONTAINER_PORT_NUM},CTLSONLY://{}:{CONTAINER_SSL_PORT_NUM},\
                 CSASLTLS://{}:{CONTAINER_SASL_SSL_PORT_NUM},\
                 CSASLPLAIN://{}:{CONTAINER_SASL_PLAINTEXT_PORT_NUM}{advertised_controller_host_listener}",
                ports.plaintext,
                ports.ssl,
                ports.sasl_plaintext,
                ports.sasl_ssl,
                this_container,
                this_container,
                this_container,
                this_container,
                this_container
            ),
        );
        env_vars.insert(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP".into(),
            format!(
                "PLAINTEXT:PLAINTEXT,TLSONLY:SSL,SASLPLAIN:SASL_PLAINTEXT,\
                 SASLTLS:SASL_SSL,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT,CONTAINER:PLAINTEXT,\
                 CTLSONLY:SSL,CSASLTLS:SASL_SSL,CSASLPLAIN:SASL_PLAINTEXT{controller_host_protocol}"
            ),
        );

        // SSL configuration (PEM format)
        env_vars.insert("KAFKA_SSL_KEYSTORE_TYPE".into(), "PEM".into());
        env_vars.insert(
            "KAFKA_SSL_KEYSTORE_LOCATION".into(),
            format!("{SECRETS_DIR}/{SSL_KEYSTORE_FILENAME}"),
        );
        env_vars.insert("KAFKA_SSL_TRUSTSTORE_TYPE".into(), "PEM".into());
        env_vars.insert(
            "KAFKA_SSL_TRUSTSTORE_LOCATION".into(),
            format!("{SECRETS_DIR}/{SSL_TRUSTSTORE_FILENAME}"),
        );

        // SASL configuration
        env_vars.insert("KAFKA_SASL_ENABLED_MECHANISMS".into(), "PLAIN".into());
        env_vars.insert(
            "KAFKA_OPTS".into(),
            format!("-Djava.security.auth.login.config={JAAS_CONFIG_PATH}"),
        );

        // Files to mount into the container
        let mut copy_to_sources = Vec::new();

        // JAAS config for SASL PLAIN
        let jaas_content = format!(
            "KafkaServer {{\n    \
             org.apache.kafka.common.security.plain.PlainLoginModule required\n    \
             username=\"{SASL_USERNAME}\"\n    \
             password=\"{SASL_PASSWORD}\"\n    \
             user_{SASL_USERNAME}=\"{SASL_PASSWORD}\";\n\
             }};\n"
        );
        copy_to_sources.push(CopyToContainer::new(jaas_content.into_bytes(), JAAS_CONFIG_PATH));

        // SSL: broker keystore (private key + certificate chain)
        let keystore_pem = format!("{}{}", certs.broker_key_pem, certs.broker_cert_pem);
        copy_to_sources.push(CopyToContainer::new(
            keystore_pem.into_bytes(),
            format!("{SECRETS_DIR}/{SSL_KEYSTORE_FILENAME}"),
        ));

        // SSL: truststore (CA certificate)
        copy_to_sources.push(CopyToContainer::new(
            certs.ca_cert_pem.clone().into_bytes(),
            format!("{SECRETS_DIR}/{SSL_TRUSTSTORE_FILENAME}"),
        ));

        Self { env_vars, copy_to_sources }
    }
}

impl Image for KafkaAllProtocols {
    fn name(&self) -> &str {
        // Built on the JVM `apache/kafka` image, not the native one: SASL
        // requires the full JVM runtime.
        BROKER_IMAGE_NAME
    }

    fn tag(&self) -> &str {
        &BROKER_IMAGE_TAG
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        // Each condition follows the log from its start, so the order of the
        // two lines (the agent starts its server on a thread of its own) does
        // not matter.
        vec![
            WaitFor::message_on_stdout("Kafka Server started"),
            WaitFor::message_on_stdout(MOCK_INJECTOR_READY_MESSAGE),
        ]
    }

    fn env_vars(&self) -> impl IntoIterator<Item = (impl Into<Cow<'_, str>>, impl Into<Cow<'_, str>>)> {
        &self.env_vars
    }

    fn expose_ports(&self) -> &[ContainerPort] {
        // No random-mapped ports — we use with_mapped_port for fixed bindings
        &[]
    }

    fn copy_to_sources(&self) -> impl IntoIterator<Item = &CopyToContainer> {
        self.copy_to_sources.iter()
    }
}

/// Manages a real Kafka cluster in Docker for integration tests.
///
/// One container per KRaft node — combined broker+controller nodes
/// ([`Type::CoKraft`]) or separate broker and controller nodes
/// ([`Type::Kraft`]) — connected via a shared Docker network. All brokers expose all four
/// security protocols. Tests choose which listener to connect to via
/// the protocol-specific bootstrap server accessors.
///
/// Shared across tests with the same [`ClusterConfig`].
pub struct KafkaCluster {
    /// The running container handles keyed by node id, kept alive for the
    /// lifetime of the cluster. Held (rather than only their ids) so
    /// [`Self::shutdown_broker`] / [`Self::start_broker`] can stop and restart
    /// the very same container.
    containers: BTreeMap<i32, ContainerAsync<KafkaAllProtocols>>,
    /// Ids of the nodes with the broker role — Java `ClusterInstance.brokerIds()`.
    broker_ids: BTreeSet<i32>,
    /// Ids of the nodes with the controller role — Java `ClusterInstance.controllerIds()`.
    controller_ids: BTreeSet<i32>,
    /// PLAINTEXT host port per broker id — Java `ClusterInstance.brokerBoundPorts()`.
    broker_ports: BTreeMap<i32, u16>,
    /// The [`BrokerProxy`] fronting each broker of a lifecycle-capable cluster.
    proxies: BTreeMap<i32, BrokerProxy>,
    /// Brokers stopped by [`Self::shutdown_broker`] and not yet restarted — the
    /// complement of Java's `aliveBrokers()` (`KafkaBroker.isShutdown()`).
    shutdown_brokers: std::sync::Mutex<BTreeSet<i32>>,
    /// Docker container IDs for all nodes (brokers first), used for cleanup.
    container_ids: Vec<String>,
    /// Docker network name, used for cleanup.
    network_name: String,
    /// Comma-separated `host:port` pairs for the PLAINTEXT listener.
    bootstrap_servers: String,
    /// Comma-separated `host:port` pairs for the SSL listener.
    ssl_bootstrap_servers: String,
    /// Comma-separated `host:port` pairs for the SASL_PLAINTEXT listener.
    sasl_plaintext_bootstrap_servers: String,
    /// Comma-separated `host:port` pairs for the SASL_SSL listener.
    sasl_ssl_bootstrap_servers: String,
    /// Comma-separated `host:port` pairs for the CONTROLLERHOST listener of
    /// every combined node, or `None` when no node publishes one
    /// ([`Type::Kraft`]).
    bootstrap_controllers: Option<String>,
    /// Comma-separated `container_name:port` pairs for the CONTAINER
    /// listener, reachable from sibling containers on the broker's
    /// Docker network. Used by the multilanguage test harness.
    container_bootstrap_servers: String,
    /// Container-network `container_name:port` pairs for the CTLSONLY (SSL)
    /// listener — the SSL twin of [`container_bootstrap_servers`], used by the
    /// gRPC backends when the run selects the SSL protocol.
    container_ssl_bootstrap_servers: String,
    /// Container-network `container_name:port` pairs for the CSASLTLS
    /// (SASL_SSL) listener — the SASL_SSL twin of [`container_bootstrap_servers`].
    container_sasl_ssl_bootstrap_servers: String,
    /// Container-network `container_name:port` pairs for the CSASLPLAIN
    /// (SASL_PLAINTEXT) listener — the SASL_PLAINTEXT twin of
    /// [`container_bootstrap_servers`].
    container_sasl_plaintext_bootstrap_servers: String,
    /// Container-network `container_name:port` pairs for the
    /// CONTROLLERCONTAINER listener of every combined node, or `None` when no
    /// node publishes one ([`Type::Kraft`]) — the container twin of
    /// [`bootstrap_controllers`].
    container_bootstrap_controllers: Option<String>,
    /// CA certificate PEM for SSL tests.
    ca_cert_pem: String,
    /// Host port of each node's MockInjector gRPC server, keyed by node id.
    mock_injector_ports: BTreeMap<i32, u16>,
    /// The config this cluster was started with.
    config: ClusterConfig,
}

impl KafkaCluster {
    /// Start a cluster matching the given config.
    ///
    /// Starts `config.brokers` containers on a shared Docker network,
    /// each with pre-reserved host ports bound via `with_mapped_port`.
    /// Advertised listeners are set to the known host ports from the
    /// start, so metadata responses contain correct reachable addresses.
    ///
    /// For multi-broker clusters, all containers start concurrently so
    /// the KRaft quorum can form (requires a majority of voters to be up).
    ///
    /// Called by [`super::cluster_pool`], not by tests directly.
    ///
    /// A bootstrap attempt that fails retryably (`is_retryable_start_error`:
    /// a reserved host port taken before Docker's bind, a broker that died
    /// during startup, or a transient Docker API failure) is retried with
    /// fresh ports after a short backoff ([`MAX_START_ATTEMPTS`]). Every failed
    /// attempt removes its containers and network before returning.
    ///
    /// # Panics
    ///
    /// Panics if the broker image is missing ([`ensure_broker_image`]), if the
    /// cluster cannot be started within [`MAX_START_ATTEMPTS`] attempts, or if
    /// ports cannot be retrieved.
    pub async fn start_with_config(config: &ClusterConfig) -> Self {
        ensure_broker_image();
        let mut last_error = String::new();
        for attempt in 1..=MAX_START_ATTEMPTS {
            match Self::try_start_with_config(config).await {
                Ok(cluster) => return cluster,
                Err(err) => {
                    // Only a lost port race, a transient broker-startup
                    // failure or a transient Docker API failure is worth
                    // retrying. Every attempt also creates a fresh Docker
                    // network, and Docker's default address pool holds only
                    // ~30 of them — retrying an unrelated failure (notably
                    // "all predefined address pools have been fully
                    // subnetted") burns more subnets and makes the real
                    // problem worse.
                    if !is_retryable_start_error(&err) {
                        panic!("Failed to start Kafka cluster (not retryable) on attempt {attempt}: {err}");
                    }
                    // The failed attempt already removed its containers and
                    // network (`try_start_with_config`); the next attempt
                    // reserves a disjoint set of ports (the failed ones stay in
                    // `RESERVED_PORTS`).
                    eprintln!("WARN: Kafka cluster start attempt {attempt}/{MAX_START_ATTEMPTS} failed: {err}");
                    last_error = err;
                    if attempt < MAX_START_ATTEMPTS {
                        // Give a busy Docker daemon room to recover before the
                        // next attempt hits it with a burst of API calls.
                        tokio::time::sleep(start_retry_backoff(attempt)).await;
                    }
                },
            }
        }
        panic!("Failed to start Kafka cluster after {MAX_START_ATTEMPTS} attempts. Last error: {last_error}");
    }

    /// One bootstrap attempt. Returns `Err` instead of panicking so
    /// [`Self::start_with_config`] can retry with fresh ports.
    async fn try_start_with_config(config: &ClusterConfig) -> Result<Self, String> {
        // Cap concurrent bootstraps (see `BOOTSTRAP_PERMITS`). Held for the
        // whole attempt — including the readiness wait — so the brokers of at
        // most `BOOTSTRAP_PERMITS` clusters are ever starting at once.
        let _permit = BOOTSTRAP_PERMITS
            .acquire()
            .await
            .map_err(|err| format!("Cluster bootstrap semaphore closed: {err}"))?;

        assert!(config.brokers >= 1, "Cluster must have at least 1 broker");

        // Generate unique names to avoid collisions between concurrent test processes
        let suffix = random_suffix(8);

        let result = Self::start_attempt(config, &suffix).await;
        if result.is_err() {
            // Every container handle of the attempt has been dropped by now,
            // which removes the containers testcontainers got to start. It
            // does not remove one whose `create` succeeded but whose `start`
            // failed (e.g. a lost port race): that container stays in Docker's
            // `Created` state, still attached to the attempt's network, so the
            // network's own removal fails too. Reap both by name.
            reap_failed_attempt(&suffix).await;
        }
        result
    }

    /// Creates the attempt's network and nodes and waits for them. Every
    /// container and the network carry `suffix` in their names, which is how
    /// [`reap_failed_attempt`] finds what a failed attempt left behind.
    async fn start_attempt(config: &ClusterConfig, suffix: &str) -> Result<Self, String> {
        let num_brokers = config.brokers;
        let network_name = attempt_network_name(suffix);

        // Reserve host ports for each broker before starting containers
        // (inside `node_specs`). This lets us set correct advertised.listeners
        // from the start, which is required because KRaft does not allow
        // dynamic updates to advertised.listeners.
        let nodes = node_specs(config, suffix);

        // Quorum voters: every node with the controller role.
        let voters: String = nodes
            .iter()
            .filter(|node| node.roles.is_controller())
            .map(|node| format!("{}@{}:9094", node.node_id, node.container_name))
            .collect::<Vec<_>>()
            .join(",");

        // Generate SSL certificates with SANs covering all broker container names
        let hostname_refs: Vec<&str> = nodes
            .iter()
            .filter(|node| node.roles.is_broker())
            .map(|node| node.container_name.as_str())
            .collect();
        let certs = test_certs::generate_test_certificates(&hostname_refs);
        let ca_cert_pem = certs.ca_cert_pem.clone();

        // Create and start all containers concurrently
        let mut handles = Vec::with_capacity(nodes.len());
        for node in &nodes {
            let kafka = KafkaAllProtocols::new(node, &voters, num_brokers, &certs);
            let net = network_name.clone();
            let name = node.container_name.clone();
            let node_id = node.node_id;
            let server_props: Vec<(String, String)> =
                config.server_properties.iter().map(|(k, v)| (k.clone(), v.clone())).collect();

            // Pre-reserved host ports to bind to container ports (brokers
            // only, plus a combined node's CONTROLLERHOST listener). A proxied
            // broker maps its backend ports; the advertised ports are bound by
            // its `BrokerProxy`.
            let mut mapped_ports: Vec<(u16, ContainerPort)> = node
                .backend_ports
                .as_ref()
                .or(node.ports.as_ref())
                .map(|ports| {
                    vec![
                        (ports.plaintext, PLAINTEXT_PORT),
                        (ports.ssl, SSL_PORT),
                        (ports.sasl_plaintext, SASL_PLAINTEXT_PORT),
                        (ports.sasl_ssl, SASL_SSL_PORT),
                    ]
                })
                .unwrap_or_default();
            if let Some(port) = node.controller_host_port {
                mapped_ports.push((port, CONTROLLER_HOST_PORT));
            }
            mapped_ports.push((node.mock_injector_port, MOCK_INJECTOR_PORT));

            handles.push(tokio::spawn(async move {
                let mut request = testcontainers::ContainerRequest::from(kafka)
                    .with_network(&net)
                    .with_container_name(&name)
                    // Bound the readiness wait. `ready_conditions` waits for
                    // "Kafka Server started" on stdout, which a container that
                    // failed to bind its ports never emits — without a deadline
                    // that future never resolves, and because the cluster is
                    // built inside a `OnceCell` (`super::cluster_pool`) it parks
                    // every test sharing this config, forever.
                    .with_startup_timeout(CONTAINER_STARTUP_TIMEOUT);
                for (host_port, container_port) in mapped_ports {
                    request = request.with_mapped_port(host_port, container_port);
                }

                for (key, value) in &server_props {
                    request = request.with_env_var(key, value);
                }

                request.start().await.map(|container| (node_id, container)).map_err(|err| {
                    // Trim the embedded container log — see
                    // `truncate_container_error`.
                    format!(
                        "Failed to start Kafka container {name}: {}",
                        truncate_container_error(&err.to_string())
                    )
                })
            }));
        }

        // Await all container starts (quorum forms once majority is up).
        // Collect every result before propagating a failure so the successful
        // containers land in `containers` and are reaped when it is dropped.
        let mut containers = BTreeMap::new();
        let mut start_error: Option<String> = None;
        for handle in handles {
            match handle.await {
                Ok(Ok((node_id, container))) => {
                    containers.insert(node_id, container);
                },
                Ok(Err(err)) => {
                    start_error.get_or_insert(err);
                },
                Err(join_err) => {
                    // Surface as an attempt failure (not a panic here) so the
                    // attempt is still reaped; not retryable.
                    start_error.get_or_insert(format!("Broker start task panicked: {join_err}"));
                },
            }
        }
        if let Some(err) = start_error {
            return Err(err);
        }

        // Collect container IDs and build bootstrap strings from the known ports
        let container_ids: Vec<String> = nodes.iter().map(|node| containers[&node.node_id].id().to_string()).collect();
        let mut plaintext_addrs = Vec::with_capacity(nodes.len());
        let mut ssl_addrs = Vec::with_capacity(nodes.len());
        let mut sasl_plaintext_addrs = Vec::with_capacity(nodes.len());
        let mut sasl_ssl_addrs = Vec::with_capacity(nodes.len());
        let mut container_addrs = Vec::with_capacity(nodes.len());
        let mut container_ssl_addrs = Vec::with_capacity(nodes.len());
        let mut container_sasl_ssl_addrs = Vec::with_capacity(nodes.len());
        let mut container_sasl_plaintext_addrs = Vec::with_capacity(nodes.len());
        let mut broker_ports = BTreeMap::new();
        let mut proxies = BTreeMap::new();
        for node in &nodes {
            let Some(ports) = node.ports.as_ref() else { continue };
            if let Some(backend) = node.backend_ports.as_ref() {
                let proxy = BrokerProxy::new(ports, backend);
                if let Err(err) = proxy.start().await {
                    // Earlier nodes' proxies are dropped with this attempt; stop them first.
                    for started in proxies.values() {
                        BrokerProxy::stop(started).await;
                    }
                    return Err(err);
                }
                proxies.insert(node.node_id, proxy);
            }
            plaintext_addrs.push(format!("127.0.0.1:{}", ports.plaintext));
            ssl_addrs.push(format!("127.0.0.1:{}", ports.ssl));
            sasl_plaintext_addrs.push(format!("127.0.0.1:{}", ports.sasl_plaintext));
            sasl_ssl_addrs.push(format!("127.0.0.1:{}", ports.sasl_ssl));
            container_addrs.push(format!("{}:{CONTAINER_PORT_NUM}", node.container_name));
            container_ssl_addrs.push(format!("{}:{CONTAINER_SSL_PORT_NUM}", node.container_name));
            container_sasl_ssl_addrs.push(format!("{}:{CONTAINER_SASL_SSL_PORT_NUM}", node.container_name));
            container_sasl_plaintext_addrs.push(format!("{}:{CONTAINER_SASL_PLAINTEXT_PORT_NUM}", node.container_name));
            broker_ports.insert(node.node_id, ports.plaintext);
        }
        let controller_addrs: Vec<String> = nodes
            .iter()
            .filter_map(|node| node.controller_host_port)
            .map(|port| format!("127.0.0.1:{port}"))
            .collect();
        let container_controller_addrs: Vec<String> = nodes
            .iter()
            .filter(|node| node.controller_host_port.is_some())
            .map(|node| format!("{}:{CONTROLLER_CONTAINER_PORT_NUM}", node.container_name))
            .collect();

        Ok(Self {
            containers,
            broker_ids: nodes
                .iter()
                .filter(|node| node.roles.is_broker())
                .map(|node| node.node_id)
                .collect(),
            controller_ids: nodes
                .iter()
                .filter(|node| node.roles.is_controller())
                .map(|node| node.node_id)
                .collect(),
            broker_ports,
            proxies,
            shutdown_brokers: std::sync::Mutex::new(BTreeSet::new()),
            container_ids,
            network_name,
            bootstrap_servers: plaintext_addrs.join(","),
            ssl_bootstrap_servers: ssl_addrs.join(","),
            sasl_plaintext_bootstrap_servers: sasl_plaintext_addrs.join(","),
            sasl_ssl_bootstrap_servers: sasl_ssl_addrs.join(","),
            bootstrap_controllers: (!controller_addrs.is_empty()).then(|| controller_addrs.join(",")),
            container_bootstrap_servers: container_addrs.join(","),
            container_ssl_bootstrap_servers: container_ssl_addrs.join(","),
            container_sasl_ssl_bootstrap_servers: container_sasl_ssl_addrs.join(","),
            container_sasl_plaintext_bootstrap_servers: container_sasl_plaintext_addrs.join(","),
            container_bootstrap_controllers: (!container_controller_addrs.is_empty())
                .then(|| container_controller_addrs.join(",")),
            ca_cert_pem,
            mock_injector_ports: nodes.iter().map(|node| (node.node_id, node.mock_injector_port)).collect(),
            config: config.clone(),
        })
    }

    /// Bootstrap servers for the PLAINTEXT listener (e.g., `"127.0.0.1:32781"`
    /// for single broker, or `"127.0.0.1:32781,127.0.0.1:32782"` for multi-broker).
    pub fn bootstrap_servers(&self) -> &str {
        &self.bootstrap_servers
    }

    /// Bootstrap servers for the SSL listener.
    pub fn ssl_bootstrap_servers(&self) -> &str {
        &self.ssl_bootstrap_servers
    }

    /// Bootstrap servers for the SASL_PLAINTEXT listener.
    pub fn sasl_plaintext_bootstrap_servers(&self) -> &str {
        &self.sasl_plaintext_bootstrap_servers
    }

    /// Bootstrap servers for the SASL_SSL listener.
    pub fn sasl_ssl_bootstrap_servers(&self) -> &str {
        &self.sasl_ssl_bootstrap_servers
    }

    /// Java `ClusterInstance.clusterId()`: the id every node is formatted with
    /// ([`CLUSTER_ID`]).
    pub fn cluster_id(&self) -> &str {
        CLUSTER_ID
    }

    /// Java `ClusterInstance.bootstrapControllers()`: the host addresses of the
    /// controllers, for a `bootstrap.controllers` (KIP-919) client, over
    /// PLAINTEXT (the CONTROLLERHOST listener). `None` for a [`Type::Kraft`]
    /// cluster, whose controller-only nodes publish no host listener.
    pub fn bootstrap_controllers(&self) -> Option<&str> {
        self.bootstrap_controllers.as_deref()
    }

    /// Bootstrap servers reachable from sibling containers attached to
    /// this cluster's Docker network — `<container_name>:9099` per
    /// broker, advertising the CONTAINER (PLAINTEXT) listener. Used by the
    /// multilanguage gRPC test harness.
    pub fn container_bootstrap_servers(&self) -> &str {
        &self.container_bootstrap_servers
    }

    /// Container-network bootstrap servers for the CTLSONLY (SSL) listener —
    /// `<container_name>:9100` per broker. The SSL twin of
    /// [`container_bootstrap_servers`](Self::container_bootstrap_servers).
    pub fn container_ssl_bootstrap_servers(&self) -> &str {
        &self.container_ssl_bootstrap_servers
    }

    /// Container-network bootstrap servers for the CSASLTLS (SASL_SSL) listener
    /// — `<container_name>:9101` per broker. The SASL_SSL twin of
    /// [`container_bootstrap_servers`](Self::container_bootstrap_servers).
    pub fn container_sasl_ssl_bootstrap_servers(&self) -> &str {
        &self.container_sasl_ssl_bootstrap_servers
    }

    /// Container-network bootstrap servers for the CSASLPLAIN (SASL_PLAINTEXT)
    /// listener — `<container_name>:9102` per broker. The SASL_PLAINTEXT twin of
    /// [`container_bootstrap_servers`](Self::container_bootstrap_servers).
    pub fn container_sasl_plaintext_bootstrap_servers(&self) -> &str {
        &self.container_sasl_plaintext_bootstrap_servers
    }

    /// The container-network twin of
    /// [`bootstrap_controllers`](Self::bootstrap_controllers):
    /// `<container_name>:9103` per combined node, the CONTROLLERCONTAINER
    /// (PLAINTEXT) listener, for a `bootstrap.controllers` client in a sibling
    /// container. `None` for a [`Type::Kraft`] cluster, as
    /// [`bootstrap_controllers`](Self::bootstrap_controllers).
    pub fn container_bootstrap_controllers(&self) -> Option<&str> {
        self.container_bootstrap_controllers.as_deref()
    }

    /// CA certificate PEM for SSL tests.
    pub fn ca_cert_pem(&self) -> &str {
        &self.ca_cert_pem
    }

    /// The config this cluster was started with.
    pub fn config(&self) -> &ClusterConfig {
        &self.config
    }

    /// Docker container IDs for all brokers.
    pub fn container_ids(&self) -> &[String] {
        &self.container_ids
    }

    /// Docker network name used by this cluster.
    pub fn network_name(&self) -> &str {
        &self.network_name
    }

    // -----------------------------------------------------------------------
    // Topology and broker lifecycle — Java `ClusterInstance` (see module docs).
    // -----------------------------------------------------------------------

    /// Java `ClusterInstance.type()`.
    pub fn cluster_type(&self) -> Type {
        self.config.cluster_type
    }

    /// Java `ClusterInstance.brokerIds()`: every node with the broker role,
    /// running or not.
    pub fn broker_ids(&self) -> BTreeSet<i32> {
        self.broker_ids.clone()
    }

    /// Java `ClusterInstance.aliveBrokers().keySet()`: the brokers not stopped by
    /// [`Self::shutdown_broker`].
    pub fn alive_broker_ids(&self) -> BTreeSet<i32> {
        let shutdown = self.shutdown_brokers.lock().expect("shutdown-broker set poisoned");
        self.broker_ids.difference(&shutdown).copied().collect()
    }

    /// Java `ClusterInstance.controllerIds()`: every node with the controller
    /// role (for [`Type::CoKraft`] that is every node).
    pub fn controller_ids(&self) -> BTreeSet<i32> {
        self.controller_ids.clone()
    }

    /// The client of `node_id`'s MockInjector (a broker or a controller), to
    /// change how that one node answers; connected at its first call.
    ///
    /// An interceptor changes the node for every client of it, and a pooled
    /// cluster is shared by tests running in parallel: on a pooled cluster the
    /// interceptor must act only on the requests of the test's own clients,
    /// for example by matching a `client.id` from
    /// [`super::test_context::TestContext::client_id`]. A broker restarted by
    /// [`Self::start_broker`] keeps its MockInjector port but loses its
    /// registrations with its JVM.
    ///
    /// # Panics
    ///
    /// Panics if the cluster has no node `node_id`.
    pub fn mock_injector(&self, node_id: i32) -> MockInjector {
        let port = self.mock_injector_ports.get(&node_id).unwrap_or_else(|| {
            panic!(
                "mock_injector: the cluster has no node {node_id} (nodes: {:?})",
                self.mock_injector_ports.keys().collect::<Vec<_>>()
            )
        });
        MockInjector::new(node_id, *port)
    }

    /// One [`MockInjector`] per node of the cluster, controllers included, in
    /// node-id order, for an interceptor that must act whichever node a
    /// request reaches. The same rules as [`Self::mock_injector`] apply: only
    /// the test's own clients on a pooled cluster, and registrations lost on
    /// a broker restart.
    pub fn mock_injector_all(&self) -> ClusterMockInjector {
        ClusterMockInjector::new(
            self.mock_injector_ports
                .iter()
                .map(|(&node_id, &port)| MockInjector::new(node_id, port))
                .collect(),
        )
    }

    /// Java `ClusterInstance.brokerBoundPorts()`: the PLAINTEXT host port of
    /// each broker, in broker-id order.
    pub fn broker_bound_ports(&self) -> Vec<u16> {
        self.broker_ports.values().copied().collect()
    }

    /// `127.0.0.1:<port>` of `broker_id`'s PLAINTEXT listener — a bootstrap
    /// address naming that one broker.
    ///
    /// # Panics
    ///
    /// Panics with Java's `"Unknown brokerId <id>"` if there is no such broker.
    pub fn broker_bootstrap_servers(&self, broker_id: i32) -> String {
        let port = self
            .broker_ports
            .get(&broker_id)
            .unwrap_or_else(|| panic!("Unknown brokerId {broker_id}"));
        format!("127.0.0.1:{port}")
    }

    /// The broker's container, after checking the lifecycle preconditions.
    ///
    /// Java's `findBrokerOrThrow` throws `IllegalArgumentException("Unknown
    /// brokerId " + id)`; the two extra checks are Docker-harness constraints
    /// (see module docs).
    fn lifecycle_container(&self, broker_id: i32) -> &ContainerAsync<KafkaAllProtocols> {
        assert!(self.broker_ids.contains(&broker_id), "Unknown brokerId {broker_id}");
        assert!(
            self.config.dedicated,
            "broker lifecycle requires a dedicated cluster (ClusterConfig::dedicated): \
             a stopped broker in a pooled cluster would leak into other tests"
        );
        assert_eq!(
            self.config.cluster_type,
            Type::Kraft,
            "broker lifecycle requires Type::Kraft: a CO_KRAFT container also hosts a controller, \
             and stopping it would stop that controller too"
        );
        &self.containers[&broker_id]
    }

    /// Java `ClusterInstance.shutdownBroker(brokerId)`: stops the broker and
    /// returns once its process has exited.
    ///
    /// `docker stop` delivers `SIGTERM`, on which Kafka runs the same controlled
    /// shutdown as Java's `BrokerServer.shutdown()`; the container (and with it
    /// the broker's data) is kept for [`Self::start_broker`].
    ///
    /// It then stops the broker's [`BrokerProxy`], so on return every client
    /// connection to the broker is closed and new connections are reset at
    /// once — what a client sees once Java's `awaitShutdown()` has returned
    /// and the broker's socket server is closed. Relying on `docker stop` alone is not
    /// equivalent: Docker's host-port forwarder (notably Docker Desktop's) can
    /// outlive the container briefly, accepting a connection it then holds for
    /// ~15 s before resetting it — long enough to stall a client whose close
    /// waits for in-flight requests.
    ///
    /// # Panics
    ///
    /// Panics on an unknown broker id, on a pooled or [`Type::CoKraft`]
    /// cluster, or if Docker fails to stop the container.
    pub async fn shutdown_broker(&self, broker_id: i32) {
        let container = self.lifecycle_container(broker_id);
        container
            .stop_with_timeout(Some(BROKER_SHUTDOWN_TIMEOUT_SECS))
            .await
            .unwrap_or_else(|err| panic!("failed to stop broker {broker_id}: {err}"));
        self.proxies[&broker_id].stop().await;
        self.shutdown_brokers
            .lock()
            .expect("shutdown-broker set poisoned")
            .insert(broker_id);
    }

    /// Java `ClusterInstance.startBroker(brokerId)`: restarts a broker stopped by
    /// [`Self::shutdown_broker`] and returns once it is serving requests.
    ///
    /// Java's `BrokerServer.startup()` blocks until the broker has registered
    /// and been unfenced; the equivalent wait here is until an admin client
    /// bootstrapped only at the restarted broker — so its bootstrap `Metadata`
    /// is answered by that broker, proving it serves requests — sees it alive
    /// in `DescribeCluster` (which may be answered by any broker). The broker comes back with the same node id, host
    /// ports and log directory — see the module docs.
    ///
    /// # Panics
    ///
    /// Panics on an unknown broker id, on a pooled or [`Type::CoKraft`]
    /// cluster, if Docker fails to start the container, or if the broker is not
    /// serving within [`BROKER_READY_TIMEOUT`].
    pub async fn start_broker(&self, broker_id: i32) {
        let container = self.lifecycle_container(broker_id);
        container
            .start()
            .await
            .unwrap_or_else(|err| panic!("failed to start broker {broker_id}: {err}"));
        self.proxies[&broker_id]
            .start()
            .await
            .unwrap_or_else(|err| panic!("failed to restart the proxy of broker {broker_id}: {err}"));
        self.shutdown_brokers
            .lock()
            .expect("shutdown-broker set poisoned")
            .remove(&broker_id);

        let expected = BTreeSet::from([broker_id]);
        wait_until_broker_sees(&self.broker_bootstrap_servers(broker_id), |alive| alive.is_superset(&expected))
            .await
            .unwrap_or_else(|last| {
                panic!("broker {broker_id} not serving within {BROKER_READY_TIMEOUT:?} of restart; last view: {last}")
            });
    }

    /// Java `ClusterInstance.waitForReadyBrokers()`: waits until every alive
    /// broker is registered and unfenced, **as seen by each alive broker**.
    ///
    /// Java waits for the controller to count the brokers as ready and then for
    /// every broker's metadata cache to hold every broker alive. Over the wire
    /// the same condition is: a `Metadata` request sent **directly to each
    /// alive broker** (its own connection, not a least-loaded pick) returns
    /// exactly [`Self::alive_broker_ids`] — a broker answers `Metadata` from its
    /// metadata cache, which lists only unfenced brokers. Java counts all
    /// brokers because its callers only wait with every broker running; the
    /// alive set makes this also usable while some broker is stopped.
    ///
    /// # Panics
    ///
    /// Panics if the brokers do not converge within [`BROKER_READY_TIMEOUT`].
    pub async fn wait_for_ready_brokers(&self) {
        let alive = self.alive_broker_ids();
        let deadline = tokio::time::Instant::now() + BROKER_READY_TIMEOUT;
        for broker_id in &alive {
            let address = self.broker_bootstrap_servers(*broker_id);
            loop {
                let last = match broker_metadata_view(&address).await {
                    Ok(view) if view == alive => break,
                    Ok(view) => format!("{view:?}"),
                    Err(err) => format!("error: {err}"),
                };
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "brokers {alive:?} not ready within {BROKER_READY_TIMEOUT:?}: broker {broker_id} last saw {last}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
    }
}

/// Metadata version for [`broker_metadata_view`]: v12 is inside the range
/// every AK 4.x broker supports (v0-v3 were removed in 4.0), and with an empty
/// topic list it asks for brokers only.
const READY_CHECK_METADATA_VERSION: i16 = 12;

/// The broker ids in the metadata cache of the broker at `address`, read with
/// a `Metadata` request over a dedicated connection to that broker alone —
/// the per-broker `metadataCache` check of Java's
/// `KafkaClusterTestKit.waitForReadyBrokers`.
///
/// The request is framed by hand over a plain `TcpStream`: this harness is
/// compiled into the external integration-test binary, which only sees the
/// crate's public API, and no public client can pin a `Metadata` request to one
/// broker (every client routes it to the least-loaded node). Only the fields
/// needed for the broker set are decoded; the encodings follow
/// `MetadataRequest.json` / `MetadataResponse.json` at v12 (flexible), with a
/// v2 request header and a v1 response header.
async fn broker_metadata_view(address: &str) -> Result<BTreeSet<i32>, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const METADATA_API_KEY: i16 = 3;
    const CORRELATION_ID: i32 = 1;
    const CLIENT_ID: &str = "cluster-lifecycle";
    const IO_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

    // Request header v2: api key, api version, correlation id, client id as a
    // (non-compact) nullable string, then an empty tagged-field section.
    let mut frame = Vec::with_capacity(64);
    frame.extend_from_slice(&[0; 4]); // size, patched below
    frame.extend_from_slice(&METADATA_API_KEY.to_be_bytes());
    frame.extend_from_slice(&READY_CHECK_METADATA_VERSION.to_be_bytes());
    frame.extend_from_slice(&CORRELATION_ID.to_be_bytes());
    frame.extend_from_slice(&(CLIENT_ID.len() as i16).to_be_bytes());
    frame.extend_from_slice(CLIENT_ID.as_bytes());
    frame.push(0);
    // Body: `Topics` as an empty compact array (length + 1 = 1) asks for
    // brokers only; `AllowAutoTopicCreation` and
    // `IncludeTopicAuthorizedOperations` false; no tagged fields.
    frame.extend_from_slice(&[1, 0, 0, 0]);
    let size = (frame.len() - 4) as i32;
    frame[..4].copy_from_slice(&size.to_be_bytes());

    let exchange = async {
        let mut stream = tokio::net::TcpStream::connect(address)
            .await
            .map_err(|err| format!("connect: {err}"))?;
        stream.write_all(&frame).await.map_err(|err| format!("send: {err}"))?;
        let mut size = [0u8; 4];
        stream.read_exact(&mut size).await.map_err(|err| format!("receive: {err}"))?;
        let size = usize::try_from(i32::from_be_bytes(size)).map_err(|_| "negative response size".to_string())?;
        let mut payload = vec![0u8; size];
        stream.read_exact(&mut payload).await.map_err(|err| format!("receive: {err}"))?;
        Ok::<_, String>(payload)
    };
    let payload = tokio::time::timeout(IO_TIMEOUT, exchange)
        .await
        .map_err(|_| format!("no response within {IO_TIMEOUT:?}"))??;
    parse_metadata_broker_ids(&payload, CORRELATION_ID)
}

/// Decodes the broker ids of a v12 `Metadata` response (v1 header) — the
/// counterpart of the request [`broker_metadata_view`] frames.
fn parse_metadata_broker_ids(payload: &[u8], correlation_id: i32) -> Result<BTreeSet<i32>, String> {
    fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8], String> {
        if buf.len() < n {
            return Err("truncated Metadata response".to_string());
        }
        let (head, tail) = buf.split_at(n);
        *buf = tail;
        Ok(head)
    }
    fn int32(buf: &mut &[u8]) -> Result<i32, String> {
        Ok(i32::from_be_bytes(take(buf, 4)?.try_into().expect("4 bytes")))
    }
    fn uvarint(buf: &mut &[u8]) -> Result<u64, String> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = take(buf, 1)?[0];
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err("unsigned varint too long".to_string())
    }
    fn skip_tagged_fields(buf: &mut &[u8]) -> Result<(), String> {
        for _ in 0..uvarint(buf)? {
            uvarint(buf)?;
            let size = uvarint(buf)?;
            take(buf, size as usize)?;
        }
        Ok(())
    }
    /// A compact (nullable) string: unsigned varint length + 1, 0 for null.
    fn skip_compact_string(buf: &mut &[u8]) -> Result<(), String> {
        let len_plus_one = uvarint(buf)?;
        if len_plus_one > 0 {
            take(buf, (len_plus_one - 1) as usize)?;
        }
        Ok(())
    }

    let mut buf = payload;
    let received = int32(&mut buf)?;
    if received != correlation_id {
        return Err(format!("correlation id {received}, expected {correlation_id}"));
    }
    skip_tagged_fields(&mut buf)?; // response header v1
    int32(&mut buf)?; // ThrottleTimeMs
    let brokers_plus_one = uvarint(&mut buf)?;
    let mut ids = BTreeSet::new();
    for _ in 1..brokers_plus_one {
        ids.insert(int32(&mut buf)?); // NodeId
        skip_compact_string(&mut buf)?; // Host
        int32(&mut buf)?; // Port
        skip_compact_string(&mut buf)?; // Rack
        skip_tagged_fields(&mut buf)?;
    }
    Ok(ids)
}

/// How long `docker stop` lets a broker run its controlled shutdown before
/// `SIGKILL`. Docker's default is 10 s; a controlled shutdown with a live
/// controller takes a second or two, so this only bounds a pathological hang.
const BROKER_SHUTDOWN_TIMEOUT_SECS: i32 = 60;

/// Bound for a broker to (re)join after a start, and for
/// [`KafkaCluster::wait_for_ready_brokers`]. Same as the initial
/// [`CONTAINER_STARTUP_TIMEOUT`]: a restart pays the same JVM start-up and
/// quorum registration.
pub const BROKER_READY_TIMEOUT: std::time::Duration = CONTAINER_STARTUP_TIMEOUT;

/// Polls `DescribeCluster` through an admin client bootstrapped **only** at
/// `bootstrap` until `condition` holds for the set of broker ids it reports.
///
/// Only the bootstrap `Metadata` is pinned to `bootstrap`; each
/// `DescribeCluster` goes to the least-loaded known broker. For a per-broker
/// view use [`broker_metadata_view`].
///
/// Returns `Err` with the last observed view (or error) on
/// [`BROKER_READY_TIMEOUT`].
async fn wait_until_broker_sees(bootstrap: &str, condition: impl Fn(&BTreeSet<i32>) -> bool) -> Result<(), String> {
    use confluent_kafka::admin::{AdminClient, AdminClientConfig};

    let props = HashMap::from([
        ("bootstrap.servers".to_string(), bootstrap.to_string()),
        ("client.id".to_string(), "cluster-lifecycle".to_string()),
        ("request.timeout.ms".to_string(), "5000".to_string()),
        ("default.api.timeout.ms".to_string(), "5000".to_string()),
        ("reconnect.backoff.max.ms".to_string(), "500".to_string()),
    ]);
    let config = AdminClientConfig::new(&props).expect("valid admin config");
    let admin = AdminClient::create(config).expect("admin client");

    let deadline = tokio::time::Instant::now() + BROKER_READY_TIMEOUT;
    let outcome = loop {
        let last = match admin.describe_cluster().nodes().get().await {
            Ok(nodes) => {
                let view: BTreeSet<i32> = nodes.iter().map(|node| node.id()).collect();
                if condition(&view) {
                    break Ok(());
                }
                format!("{view:?}")
            },
            Err(err) => format!("error: {err}"),
        };
        if tokio::time::Instant::now() >= deadline {
            break Err(last);
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    };
    admin.close_with_timeout(std::time::Duration::from_secs(5)).await;
    outcome
}

/// Docker network name of the bootstrap attempt identified by `suffix`.
fn attempt_network_name(suffix: &str) -> String {
    format!("kafka-net-{suffix}")
}

/// Removes everything a failed bootstrap attempt left in Docker: every
/// container whose name carries the attempt's `suffix` — including ones that
/// were created but never started — and then the attempt's network.
///
/// Best effort: failures are logged, not returned, because the attempt's own
/// error is the one worth reporting. Containers go first, since Docker refuses
/// to remove a network that still has endpoints.
async fn reap_failed_attempt(suffix: &str) {
    let name_filter = format!("name={suffix}");
    let ids = match docker_cli(&["ps", "-aq", "--filter", &name_filter]).await {
        Ok(stdout) => stdout,
        Err(err) => {
            eprintln!("WARN: could not list containers of failed cluster attempt {suffix}: {err}");
            String::new()
        },
    };
    let ids: Vec<&str> = ids.split_whitespace().collect();
    if !ids.is_empty() {
        let mut args = vec!["rm", "-f", "-v"];
        args.extend(&ids);
        match docker_cli(&args).await {
            Ok(_) => eprintln!(
                "WARN: reaped {} leftover container(s) of failed cluster attempt {suffix}",
                ids.len()
            ),
            Err(err) => eprintln!("WARN: could not remove containers {ids:?} of failed cluster attempt: {err}"),
        }
    }

    let network = attempt_network_name(suffix);
    let network_filter = format!("name=^{network}$");
    match docker_cli(&["network", "ls", "-q", "--filter", &network_filter]).await {
        Ok(found) if found.trim().is_empty() => {},
        Ok(_) => {
            if let Err(err) = docker_cli(&["network", "rm", &network]).await {
                eprintln!("WARN: could not remove network {network} of failed cluster attempt: {err}");
            }
        },
        Err(err) => eprintln!("WARN: could not look up network {network} of failed cluster attempt: {err}"),
    }
}

/// Runs `docker <args>` off the async runtime, bounded by
/// [`DOCKER_CLI_TIMEOUT`], returning stdout on success.
async fn docker_cli(args: &[&str]) -> Result<String, String> {
    let owned: Vec<String> = args.iter().map(|arg| (*arg).to_string()).collect();
    let run = tokio::task::spawn_blocking(move || std::process::Command::new("docker").args(&owned).output());
    let output = tokio::time::timeout(DOCKER_CLI_TIMEOUT, run)
        .await
        .map_err(|_| format!("`docker {}` timed out after {DOCKER_CLI_TIMEOUT:?}", args.join(" ")))?
        .map_err(|err| format!("`docker {}` task failed: {err}", args.join(" ")))?
        .map_err(|err| format!("could not run `docker {}`: {err}", args.join(" ")))?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(format!(
            "`docker {}` failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

/// Generates a random hexadecimal suffix of the given byte length
/// (producing `2 * len` hex characters).
fn random_suffix(len: usize) -> String {
    let mut buf = String::with_capacity(len * 2);
    for _ in 0..len {
        let byte: u8 = rand::random();
        let _ = write!(buf, "{byte:02x}");
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::{
        BROKER_IMAGE_NAME, MAX_START_ATTEMPTS, attempt_network_name, broker_image, docker_cli, ensure_broker_image,
        inspect_image, is_port_allocation_error, is_retryable_start_error, is_transient_docker_api_error,
        missing_broker_image_message, random_suffix, reap_failed_attempt, start_retry_backoff,
    };

    #[test]
    fn recognizes_linux_docker_wording() {
        assert!(is_port_allocation_error(
            "Bind for 0.0.0.0:54321 failed: port is already allocated"
        ));
    }

    #[test]
    fn recognizes_colima_macos_wording() {
        assert!(is_port_allocation_error(
            "Failed to start Kafka container kafka-1-abc: failed to start a container: \
             Docker responded with status code 500: failed to set up container networking: \
             driver failed programming external connectivity on endpoint kafka-1-abc (deadbeef): \
             failed to bind host port 0.0.0.0:51460/tcp: address already in use"
        ));
    }

    #[test]
    fn does_not_retry_unrelated_errors() {
        assert!(!is_port_allocation_error(
            "all predefined address pools have been fully subnetted"
        ));
    }

    /// The error observed on Docker Desktop for macOS (PLAN Phase 20), as
    /// testcontainers formats a bollard `RequestTimeoutError` from the
    /// network-exists check, in both the observed and the full wording.
    #[test]
    fn retries_docker_api_timeouts() {
        assert!(is_retryable_start_error(
            "Failed to start Kafka container kafka-broker-0-abc: failed to list networks: Timeout"
        ));
        assert!(is_retryable_start_error(
            "Failed to start Kafka container kafka-broker-0-abc: failed to list networks: Timeout error"
        ));
        assert!(is_retryable_start_error(
            "Failed to start Kafka container kafka-controller-3000-abc: failed to create a container: Timeout error"
        ));
    }

    #[test]
    fn retries_daemon_connection_failures() {
        assert!(is_retryable_start_error(
            "Failed to start Kafka container kafka-1-abc: failed to create a network: Error in the hyper legacy \
             client: client error (Connect)"
        ));
        assert!(is_retryable_start_error(
            "Failed to start Kafka container kafka-1-abc: failed to inspect a container: Connection reset by peer \
             (os error 54)"
        ));
        assert!(is_retryable_start_error(
            "Failed to start Kafka container kafka-1-abc: failed to start a container: Connection refused (os error 61)"
        ));
        assert!(is_retryable_start_error(
            "Failed to start Kafka container kafka-1-abc: failed to initialize a docker client: Socket not found: \
             /var/run/docker.sock"
        ));
    }

    #[test]
    fn retries_docker_api_server_errors() {
        assert!(is_retryable_start_error(
            "Failed to start Kafka container kafka-1-abc: failed to start a container: Docker responded with \
             status code 500: context deadline exceeded"
        ));
        assert!(is_retryable_start_error(
            "Failed to start Kafka container kafka-1-abc: failed to list networks: Docker responded with status \
             code 503: service unavailable"
        ));
        assert!(!is_transient_docker_api_error(
            "Failed to start Kafka container kafka-1-abc: failed to create a container: Docker responded with \
             status code 409: Conflict. The container name is already in use"
        ));
        assert!(!is_transient_docker_api_error(
            "failed to create a container: Docker responded with status code 404: No such image"
        ));
    }

    /// The subnet-exhaustion guard wins over every retryable class: the
    /// error arrives as a 500, which would otherwise be retried.
    #[test]
    fn never_retries_address_pool_exhaustion() {
        assert!(!is_retryable_start_error(
            "Failed to start Kafka container kafka-1-abc: failed to create a network: Docker responded with \
             status code 500: all predefined address pools have been fully subnetted"
        ));
    }

    #[test]
    fn keeps_existing_retry_classes() {
        assert!(is_retryable_start_error(
            "Bind for 0.0.0.0:54321 failed: port is already allocated"
        ));
        assert!(is_retryable_start_error(
            "container is not ready: End of stream reached before finding message: Kafka Server started"
        ));
        assert!(!is_retryable_start_error(
            "Failed to start Kafka container kafka-1-abc: failed to pull the image 'apache/kafka:4.2.0', error: \
             unauthorized"
        ));
    }

    /// Removes whatever the reap test staged, however the test ends — a
    /// leaked `kafka-net-*` network costs one of Docker's ~30 default subnets
    /// for good. Synchronous `docker` calls, since `Drop` cannot await.
    struct StagedAttemptCleanup {
        suffix: String,
    }

    impl Drop for StagedAttemptCleanup {
        fn drop(&mut self) {
            let docker = |args: &[&str]| std::process::Command::new("docker").args(args).output().ok();
            let name_filter = format!("name={}", self.suffix);
            if let Some(out) = docker(&["ps", "-aq", "--filter", &name_filter]) {
                for id in String::from_utf8_lossy(&out.stdout).split_whitespace() {
                    let _ = docker(&["rm", "-f", "-v", id]);
                }
            }
            let _ = docker(&["network", "rm", &attempt_network_name(&self.suffix)]);
        }
    }

    /// A broker image that was never built is reported, with the command that
    /// builds it, before testcontainers would try to pull it.
    #[test]
    fn missing_broker_image_names_the_build_command() {
        let image = format!("{BROKER_IMAGE_NAME}:0.0.0-nonexistent-{}", random_suffix(8));
        let err = inspect_image(&image).expect_err("an image that was never built");
        assert!(!err.is_empty(), "docker's error is carried");
        let message = missing_broker_image_message(&image, &err, "make -C tools/mockinjector image");
        assert_eq!(
            message,
            format!(
                "The integration-test broker image {image} is not available locally ({err}).\n\
                 Build it from the repository root with `make -C tools/mockinjector image`."
            )
        );
    }

    /// A failed attempt can leave a container that was created but never
    /// started, still attached to the attempt's network (PLAN Phase 20).
    /// Stage exactly that with the broker image (`docker create` does not
    /// start it) and check both are gone after the reap.
    #[tokio::test]
    async fn reap_removes_created_containers_and_network() {
        let suffix = random_suffix(8);
        let network = attempt_network_name(&suffix);
        // The broker image is built locally and never pulled: require it, as
        // a cluster start does. The creates below use `--pull never`, so none
        // of the bounded calls can turn into a pull.
        ensure_broker_image();
        let image = broker_image();

        // Created before anything is staged, so every exit path cleans up.
        let _cleanup = StagedAttemptCleanup { suffix: suffix.clone() };
        docker_cli(&["network", "create", &network]).await.expect("create network");
        for name in [
            format!("kafka-broker-0-{suffix}"),
            format!("kafka-controller-3000-{suffix}"),
        ] {
            docker_cli(&[
                "create",
                "--pull",
                "never",
                "--name",
                &name,
                "--network",
                &network,
                &image,
            ])
            .await
            .expect("create container");
        }

        reap_failed_attempt(&suffix).await;

        let name_filter = format!("name={suffix}");
        let left = docker_cli(&["ps", "-aq", "--filter", &name_filter])
            .await
            .expect("list containers");
        assert!(left.trim().is_empty(), "containers left behind: {left}");
        let network_filter = format!("name=^{network}$");
        let left = docker_cli(&["network", "ls", "-q", "--filter", &network_filter])
            .await
            .expect("list networks");
        assert!(left.trim().is_empty(), "network left behind: {left}");
    }

    #[test]
    fn backoff_grows_and_is_capped() {
        let secs: Vec<u64> = (1..=MAX_START_ATTEMPTS)
            .map(|attempt| start_retry_backoff(attempt).as_secs())
            .collect();
        assert_eq!(secs, vec![1, 2, 4, 8, 8, 8]);
    }
}
