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

//! Cluster configuration descriptor for integration tests.
//!
//! Describes the shape of a Kafka cluster that a group of tests needs.
//! Tests with identical `ClusterConfig` share one cluster, so that
//! starting it is paid once for many tests.

use std::collections::BTreeMap;

use super::kafka_cluster::SASL_USERNAME;

/// Describes cluster requirements for a group of tests.
///
/// Tests with identical `ClusterConfig` share one cluster.
/// The `Hash` and `Eq` implementations ensure that identical
/// configurations map to the same pool entry.
///
/// Every broker serves all four security protocols (PLAINTEXT, SSL,
/// SASL_PLAINTEXT, SASL_SSL), so tests choose which listener to connect to
/// rather than requesting a specific security mode.
#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub struct ClusterConfig {
    /// Number of brokers (default: 1).
    pub brokers: u16,
    /// Server properties of every node, under their Kafka names.
    ///
    /// `BTreeMap` is used instead of `HashMap` so that `Hash` is deterministic.
    pub server_properties: BTreeMap<String, String>,
    /// KRaft topology — Java `ClusterConfig.clusterTypes()` / `@ClusterTest(types = ...)`.
    ///
    /// Defaults to [`Type::CoKraft`]. Java's `@ClusterTest` default runs *both*
    /// types; here a config names exactly one.
    pub cluster_type: Type,
    /// Number of controllers — Java `@ClusterTest(controllers = ...)`, defaulting
    /// to 1 as there. Nodes of their own for [`Type::Kraft`]; the first
    /// `controllers` nodes for [`Type::CoKraft`].
    pub controllers: u16,
    /// Number of log directories of each broker — Java
    /// `@ClusterTest(disksPerBroker = ...)` (default: 1).
    pub disks_per_broker: u16,
    /// Whether the SASL listeners also accept OAUTHBEARER, with the tokens of the
    /// test server's login server ([`super::oauth`]).
    pub oauth: bool,
    /// Whether this test gets its **own** cluster instead of a pooled one.
    ///
    /// Java's `ClusterTestExtensions` starts a fresh cluster per test invocation;
    /// the Rust harness pools clusters by config for speed (see
    /// [`super::cluster_pool`]). A test that stops brokers must not share its
    /// cluster, so it sets this flag: [`super::test_context::TestContext`] then
    /// starts a private cluster and destroys it when the context is dropped,
    /// including on panic.
    pub dedicated: bool,
}

/// The type of cluster requested — Java `org.apache.kafka.common.test.api.Type`.
#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq)]
pub enum Type {
    /// Java `Type.KRAFT`: dedicated controller node(s) (`process.roles=controller`)
    /// plus broker-only nodes (`process.roles=broker`). Stopping a broker never
    /// affects the KRaft quorum. Node ids follow Java's `TestKitNodes`: brokers
    /// from `BROKER_ID_OFFSET` (0), controllers from `CONTROLLER_ID_OFFSET` (3000).
    Kraft,
    /// Java `Type.CO_KRAFT`: the first [`ClusterConfig::controllers`] nodes run
    /// `process.roles=broker,controller` and the others `process.roles=broker`,
    /// numbered from 0.
    CoKraft,
}

impl ClusterConfig {
    /// Multi-broker cluster with no extra properties.
    pub fn with_brokers(brokers: u16) -> Self {
        Self { brokers, ..Self::default() }
    }

    /// Single broker with custom server properties.
    pub fn with_properties(props: BTreeMap<String, String>) -> Self {
        Self { server_properties: props, ..Self::default() }
    }

    /// A dedicated (non-pooled) [`Type::Kraft`] cluster with `brokers` broker
    /// nodes and `controllers` controller nodes — the shape Java's
    /// `@ClusterTest(types = {Type.KRAFT}, brokers = N, controllers = M)` builds.
    /// Required by the broker-lifecycle API (`shutdown_broker` / `start_broker`).
    pub fn kraft_dedicated(brokers: u16, controllers: u16) -> Self {
        Self {
            brokers,
            cluster_type: Type::Kraft,
            controllers,
            dedicated: true,
            ..Self::default()
        }
    }

    /// Returns this config with `props` as its server properties.
    pub fn set_server_properties(mut self, props: BTreeMap<String, String>) -> Self {
        self.server_properties = props;
        self
    }
}

impl Default for ClusterConfig {
    /// Default single-broker cluster with no extra properties.
    fn default() -> Self {
        Self {
            brokers: 1,
            server_properties: BTreeMap::new(),
            cluster_type: Type::CoKraft,
            controllers: 1,
            disks_per_broker: 1,
            oauth: false,
            dedicated: false,
        }
    }
}

/// Single-broker cluster with the standard KRaft authorizer enabled, used by
/// the ACL admin RPC integration tests (finding #11).
///
/// `authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer`
/// turns on ACL enforcement; `super.users` grants the test client blanket
/// access so it is never locked out of managing ACLs.
///
/// Both principals the client may authenticate as are super users, so the ACL
/// round-trip scenarios pass identically in every protocol run:
///   - `User:ANONYMOUS` — the principal over the PLAINTEXT and SSL listeners
///     (one-way TLS, no client cert), used by the plaintext and SSL runs;
///   - `User:{SASL_USERNAME}` — the SASL/PLAIN principal the SASL_SSL run
///     authenticates as.
pub fn authorizer_single_broker() -> ClusterConfig {
    let mut props = BTreeMap::new();
    props.insert(
        "authorizer.class.name".to_string(),
        "org.apache.kafka.metadata.authorizer.StandardAuthorizer".to_string(),
    );
    // Semicolon-separated (Kafka's super.users delimiter).
    props.insert("super.users".to_string(), format!("User:ANONYMOUS;User:{SASL_USERNAME}"));
    ClusterConfig::with_properties(props)
}

/// Single-broker cluster on which a **real ACL denial is reachable**: the
/// `StandardAuthorizer` is enabled, `User:ANONYMOUS` is deliberately *not* a super
/// user, and everything is allowed when no ACL matches.
///
/// # Why the third property is required, not a convenience
///
/// Dropping `allow.everyone.if.no.acl.found` (so it takes Kafka's default
/// `false`) does not merely lock the test client out — **the broker never starts
/// at all**: the brokers and the controller authenticate to each other over
/// PLAINTEXT listeners, as `User:ANONYMOUS` — the very principal the test client
/// uses — so their own registration requests would be refused. Super-user status
/// for the broker and for the test client is one bit here, and separating them
/// would need an authenticated inter-broker listener.
///
/// With the implicit allow in place the broker boots, the client can still manage
/// ACLs and topics, and an **explicit DENY** for `User:ANONYMOUS` still binds —
/// `StandardAuthorizer` gives a matching DENY precedence over the implicit allow.
/// That is what makes a genuine, live-authorizer denial observable, which
/// `PLAN-multilanguage-admin.md` §D3 recorded as unreachable on the assumption
/// that `User:ANONYMOUS` had to be a super user.
///
/// Kept separate from [`authorizer_single_broker`] rather than replacing it: the
/// ACL round-trip scenarios need a principal that may freely manage ACLs *and*
/// read every topic, and this fixture's DENY rules would interfere with them.
pub fn authorizer_deny_reachable_single_broker() -> ClusterConfig {
    let mut props = BTreeMap::new();
    props.insert(
        "authorizer.class.name".to_string(),
        "org.apache.kafka.metadata.authorizer.StandardAuthorizer".to_string(),
    );
    // Any principal that is not the one the test client authenticates as.
    props.insert("super.users".to_string(), "User:nobody".to_string());
    props.insert("allow.everyone.if.no.acl.found".to_string(), "true".to_string());
    ClusterConfig::with_properties(props)
}

/// Single broker that requires a client certificate on its SSL listener
/// ([`super::client_certificate::ClientCertificate`]).
pub fn client_certificate_single_broker() -> ClusterConfig {
    ClusterConfig::with_properties(BTreeMap::from([(
        "listener.name.ssl.ssl.client.auth".to_string(),
        "required".to_string(),
    )]))
}

/// A single-broker cluster whose transaction-state log is replicated with a
/// factor of 1, so the transaction coordinator is usable on one node (the
/// defaults require three replicas).
///
/// Shared by the admin transaction RPC tests and the single-broker producer
/// transaction translations (`ProducerIntegrationTest`,
/// `TransactionsWithMaxInFlightOneTest`), which all key transaction state on
/// per-test transactional ids and so can share one pooled cluster.
pub fn txn_single_broker() -> ClusterConfig {
    let mut props = BTreeMap::new();
    props.insert("transaction.state.log.replication.factor".to_string(), "1".to_string());
    props.insert("transaction.state.log.min.isr".to_string(), "1".to_string());
    ClusterConfig::with_properties(props)
}

/// A single broker with two log directories, so an actual cross-directory
/// replica move is possible.
pub fn two_log_dir_cluster() -> ClusterConfig {
    ClusterConfig { disks_per_broker: 2, ..ClusterConfig::default() }
}

/// A single broker whose SASL listeners also accept OAUTHBEARER
/// ([`ClusterConfig::oauth`]).
pub fn oauth_single_broker() -> ClusterConfig {
    ClusterConfig { oauth: true, ..ClusterConfig::default() }
}

/// Canonical KIP-848 3-broker cluster config shared across the consumer
/// integration suites.
///
/// The `server_properties` here are the *superset* of the broker tuning knobs
/// that the individual `PlaintextConsumer*Test` suites used to set in their own
/// private config helpers. All of these are harmless to apply universally:
///
/// - `group.coordinator.rebalance.protocols=classic,consumer` enables KIP-848.
/// - `offsets.topic.replication.factor=3` / `offsets.topic.num.partitions=1`
///   shape the internal offsets topic.
/// - `group.min.session.timeout.ms=100` / `group.max.session.timeout.ms=60000`
///   only *widen* the accepted session-timeout window.
/// - `group.consumer.heartbeat.interval.ms=500` /
///   `group.consumer.min.heartbeat.interval.ms=500` only *speed up* the
///   KIP-848 heartbeat round-trip so rebalances settle fast.
/// - `group.initial.rebalance.delay.ms=10` speeds the first rebalance.
///
/// The only behaviorally-observable difference between suites is
/// `num.partitions`, the partition count of the topics these suites let the
/// broker create. It is therefore the single parameter: suites that mirror Java's `createTopic(name, 2, ...)`
/// pass `2`, the single-partition suites pass `1`.
///
/// Routing every compatible suite through this one helper keeps the cluster
/// pool ([`super::cluster_pool`]) keyed on a single `ClusterConfig` per distinct
/// `num_partitions`, so they all share one cluster instead of each starting
/// its own.
pub fn kip848_3_broker(num_partitions: u16) -> ClusterConfig {
    let mut props = BTreeMap::new();
    props.insert(
        "group.coordinator.rebalance.protocols".to_string(),
        "classic,consumer".to_string(),
    );
    props.insert("offsets.topic.replication.factor".to_string(), "3".to_string());
    props.insert("offsets.topic.num.partitions".to_string(), "1".to_string());
    props.insert("group.min.session.timeout.ms".to_string(), "100".to_string());
    props.insert("group.max.session.timeout.ms".to_string(), "60000".to_string());
    props.insert("group.consumer.heartbeat.interval.ms".to_string(), "500".to_string());
    props.insert("group.consumer.min.heartbeat.interval.ms".to_string(), "500".to_string());
    props.insert("group.initial.rebalance.delay.ms".to_string(), "10".to_string());
    props.insert("num.partitions".to_string(), num_partitions.to_string());
    let mut cfg = ClusterConfig::with_brokers(3);
    cfg.server_properties = props;
    cfg
}

/// The first broker release with `group.consumer.assignment.interval.ms`
/// (KIP-1263, KAFKA-20291, Kafka 4.3). An older broker ignores the config and
/// assigns as soon as the target changes, which is the `0` behaviour.
pub const ASSIGNMENT_INTERVAL_RELEASE: (u32, u32) = (4, 3);

/// Whether this run's broker ([`super::kafka_cluster::broker_release`]) has
/// `group.consumer.assignment.interval.ms`.
pub fn broker_has_assignment_interval() -> bool {
    super::kafka_cluster::broker_release() >= ASSIGNMENT_INTERVAL_RELEASE
}

/// `cfg` with `group.consumer.assignment.interval.ms` set: one
/// `@ClusterTest(serverProperties = ...)` arm of a Java test that runs on both
/// `0` and `1000`. Pooled like `cfg`: the pool keys on the whole config, so each
/// interval value is one more pooled cluster.
pub fn with_assignment_interval(mut cfg: ClusterConfig, interval_ms: u32) -> ClusterConfig {
    cfg.server_properties
        .insert("group.consumer.assignment.interval.ms".to_string(), interval_ms.to_string());
    cfg
}

/// Report that `test` (on `backend`) skipped itself for `reason`, with the
/// broker release of this run. Written to [`std::io::stderr`], not with
/// `eprintln!`, so that libtest does not capture it and it shows in a CI log
/// for a passing test too, beside the arm's `ArmTimer` line.
pub fn log_assignment_interval_skip(test: &str, backend: &str, reason: &str) {
    use std::io::Write;

    // The arm label the test name's suffix and `ArmTimer`'s line use:
    // `factory.name()` of a gRPC backend is `python` / `python_async` / `c` /
    // `dotnet` / `dotnet_async`, its arm the same name after `grpc_`; `rust` is
    // both.
    let backend = match backend {
        "rust" => backend.to_string(),
        grpc => format!("grpc_{grpc}"),
    };
    let (major, minor) = super::kafka_cluster::broker_release();
    // Best effort, as `ArmTimer`'s line: a closed stderr must not panic the test.
    let _ = writeln!(
        std::io::stderr(),
        "[multilanguage] {test} backend={backend} skipped: {reason} (broker {major}.{minor})"
    );
}

/// The cluster of an `_assignment_interval_<interval_ms>` arm:
/// [`with_assignment_interval`] on a broker that has the config, `cfg`
/// unchanged on an older one, where the arm skips itself, so that a skipped
/// arm shares `cfg`'s pooled cluster instead of starting one of its own.
pub fn assignment_interval_arm(cfg: ClusterConfig, interval_ms: u32) -> ClusterConfig {
    if broker_has_assignment_interval() {
        with_assignment_interval(cfg, interval_ms)
    } else {
        cfg
    }
}
