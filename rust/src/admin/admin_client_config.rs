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

//! Configuration for the `KafkaAdminClient`.
//!
//! Corresponds to `org.apache.kafka.clients.admin.AdminClientConfig`: the keys
//! are defined on a `ConfigDef` in Java's order
//! and parsed and validated by it, and the configuration answers Java's
//! `AbstractConfig` getters.
//!
//! Not defined, and so reported by [`AdminClientConfig::unused`] and the
//! client's [`AdminClientConfig::log_unused`] line when set:
//!
//! - `metric.reporters`, a list of classes: a configuration never takes a
//!   class (CLAUDE.md §2).
//! - `security.providers`: Java's JCA security providers have no counterpart.
//! - `config.providers`: config providers are not translated, so the key is
//!   left undefined and a value set for it is reported as unused, rather than
//!   accepted and ignored.
//! - `enable.metrics.push`: KIP-714 client telemetry is not implemented, so
//!   the key is left undefined and a value set for it is reported as unused,
//!   rather than accepted and ignored.
//!
//! `AbstractConfig`'s `getPassword`, `typeOf`, `originals*()` and `values*()`
//! are not translated yet: each needs a public type the crate does not have
//! (`Password`, `ConfigDef.Type`, Java's `RecordingMap`). See `CHANGELOG.md`.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::LazyLock;

use crate::common::Error;
use crate::common::config::abstract_config::{AbstractConfig, ConfigMap, ValuesReader, string_originals};
use crate::common::config::config_def::{
    CaseInsensitiveValidString, ConfigDef, Importance, Range, Type, ValidList, ValidString,
};
use crate::common::config::{SaslConfigs, SslConfigs};
use crate::common::security::auth::SecurityProtocol;
use crate::{ClientDnsLookup, CommonClientConfigs, MetadataRecoveryStrategy};

/// Java's `AdminClientConfig.CONFIG`, built in its static initializer.
static CONFIG: LazyLock<ConfigDef> = LazyLock::new(|| {
    ConfigDef::new()
        .define_with_validator(
            AdminClientConfig::BOOTSTRAP_SERVERS_CONFIG,
            Type::List,
            Vec::<String>::new(),
            ValidList::any_non_duplicate_values(true, false),
            Importance::High,
        )
        .define_with_validator(
            AdminClientConfig::BOOTSTRAP_CONTROLLERS_CONFIG,
            Type::List,
            Vec::<String>::new(),
            ValidList::any_non_duplicate_values(true, false),
            Importance::High,
        )
        .define(AdminClientConfig::CLIENT_ID_CONFIG, Type::String, "", Importance::Medium)
        .define_with_validator(
            AdminClientConfig::METADATA_MAX_AGE_CONFIG,
            Type::Long,
            5 * 60 * 1000_i64,
            Range::at_least(0),
            Importance::Low,
        )
        .define_with_validator(
            CommonClientConfigs::SEND_BUFFER_CONFIG,
            Type::Int,
            128 * 1024,
            Range::at_least(CommonClientConfigs::SEND_BUFFER_LOWER_BOUND),
            Importance::Medium,
        )
        .define_with_validator(
            CommonClientConfigs::RECEIVE_BUFFER_CONFIG,
            Type::Int,
            64 * 1024,
            Range::at_least(CommonClientConfigs::RECEIVE_BUFFER_LOWER_BOUND),
            Importance::Medium,
        )
        .define_with_validator(
            AdminClientConfig::RECONNECT_BACKOFF_MS_CONFIG,
            Type::Long,
            50_i64,
            Range::at_least(0_i64),
            Importance::Low,
        )
        .define_with_validator(
            AdminClientConfig::RECONNECT_BACKOFF_MAX_MS_CONFIG,
            Type::Long,
            1000_i64,
            Range::at_least(0_i64),
            Importance::Low,
        )
        .define_with_validator(
            AdminClientConfig::RETRY_BACKOFF_MS_CONFIG,
            Type::Long,
            CommonClientConfigs::DEFAULT_RETRY_BACKOFF_MS,
            Range::at_least(0_i64),
            Importance::Low,
        )
        .define_with_validator(
            AdminClientConfig::RETRY_BACKOFF_MAX_MS_CONFIG,
            Type::Long,
            CommonClientConfigs::DEFAULT_RETRY_BACKOFF_MAX_MS,
            Range::at_least(0_i64),
            Importance::Low,
        )
        .define_with_validator(
            AdminClientConfig::BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG,
            Type::Long,
            CommonClientConfigs::DEFAULT_BOOTSTRAP_RESOLVE_TIMEOUT_MS,
            Range::at_least(0_i64),
            Importance::High,
        )
        // Java defines `enable.metrics.push` here; it is left undefined until KIP-714
        // client telemetry is implemented.
        .define_with_validator(
            AdminClientConfig::REQUEST_TIMEOUT_MS_CONFIG,
            Type::Int,
            30000,
            Range::at_least(0),
            Importance::Medium,
        )
        .define(
            AdminClientConfig::SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG,
            Type::Long,
            CommonClientConfigs::DEFAULT_SOCKET_CONNECTION_SETUP_TIMEOUT_MS,
            Importance::Medium,
        )
        .define(
            CommonClientConfigs::SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_CONFIG,
            Type::Long,
            CommonClientConfigs::DEFAULT_SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS,
            Importance::Medium,
        )
        .define(
            AdminClientConfig::CONNECTIONS_MAX_IDLE_MS_CONFIG,
            Type::Long,
            5 * 60 * 1000_i64,
            Importance::Medium,
        )
        .define_with_validator(
            AdminClientConfig::RETRIES_CONFIG,
            Type::Int,
            i32::MAX,
            Range::between(0, i32::MAX),
            Importance::Low,
        )
        .define_with_validator(
            AdminClientConfig::DEFAULT_API_TIMEOUT_MS_CONFIG,
            Type::Int,
            60000,
            Range::at_least(0),
            Importance::Medium,
        )
        .define_with_validator(
            CommonClientConfigs::METRICS_SAMPLE_WINDOW_MS_CONFIG,
            Type::Long,
            30000_i64,
            Range::at_least(0),
            Importance::Low,
        )
        .define_with_validator(
            CommonClientConfigs::METRICS_NUM_SAMPLES_CONFIG,
            Type::Int,
            2,
            Range::at_least(1),
            Importance::Low,
        )
        // `metric.reporters` is a list of classes (CLAUDE.md §2): not defined.
        .define_with_validator(
            CommonClientConfigs::METRICS_RECORDING_LEVEL_CONFIG,
            Type::String,
            "INFO",
            ValidString::r#in(&["INFO", "DEBUG", "TRACE"]),
            Importance::Low,
        )
        .define_with_validator(
            AdminClientConfig::CLIENT_DNS_LOOKUP_CONFIG,
            Type::String,
            ClientDnsLookup::UseAllDnsIps.config_value(),
            ValidString::r#in(&[
                ClientDnsLookup::UseAllDnsIps.config_value(),
                ClientDnsLookup::ResolveCanonicalBootstrapServersOnly.config_value(),
            ]),
            Importance::Medium,
        )
        // security support; `security.providers` (JCA providers) is not defined.
        .define_with_validator(
            AdminClientConfig::SECURITY_PROTOCOL_CONFIG,
            Type::String,
            CommonClientConfigs::DEFAULT_SECURITY_PROTOCOL,
            CaseInsensitiveValidString::r#in(&SecurityProtocol::names()),
            Importance::Medium,
        )
        .with_client_ssl_support()
        .with_client_sasl_support()
        .define_with_validator(
            CommonClientConfigs::METADATA_RECOVERY_STRATEGY_CONFIG,
            Type::String,
            CommonClientConfigs::DEFAULT_METADATA_RECOVERY_STRATEGY,
            CaseInsensitiveValidString::r#in(&["NONE", "REBOOTSTRAP"]),
            Importance::Low,
        )
        .define_with_validator(
            CommonClientConfigs::METADATA_RECOVERY_REBOOTSTRAP_TRIGGER_MS_CONFIG,
            Type::Long,
            CommonClientConfigs::DEFAULT_METADATA_RECOVERY_REBOOTSTRAP_TRIGGER_MS,
            Range::at_least(0),
            Importance::Low,
        )
        .define(
            AdminClientConfig::METADATA_CLUSTER_CHECK_ENABLE_CONFIG,
            Type::Boolean,
            true,
            Importance::Low,
        )
    // Java ends the chain with `config.providers`; it is left undefined until config
    // providers are translated.
});

/// The AdminClient configuration class, which also contains constants for
/// configuration entry names.
#[doc(alias = "org.apache.kafka.clients.admin.AdminClientConfig")]
pub struct AdminClientConfig {
    /// The originals, the parsed values and the keys used so far.
    config: AbstractConfig,
    /// The keys the typed fields below were read from, which the client marks
    /// used when it is built from this configuration (`ValuesReader`).
    read_keys: Vec<&'static str>,
    bootstrap_servers: Vec<String>,
    bootstrap_controllers: Vec<String>,
    client_dns_lookup: ClientDnsLookup,
    client_id: String,
    request_timeout_ms: i32,
    default_api_timeout_ms: i32,
    retries: i32,
    retry_backoff_ms: i64,
    retry_backoff_max_ms: i64,
    bootstrap_resolve_timeout_ms: i64,
    reconnect_backoff_ms: i64,
    reconnect_backoff_max_ms: i64,
    connections_max_idle_ms: i64,
    send_buffer_bytes: i32,
    receive_buffer_bytes: i32,
    metadata_max_age_ms: i64,
    socket_connection_setup_timeout_ms: i64,
    socket_connection_setup_timeout_max_ms: i64,
    metadata_recovery_strategy: MetadataRecoveryStrategy,
    metadata_recovery_rebootstrap_trigger_ms: i64,
    metadata_cluster_check_enable: bool,

    // --- Security ---
    /// `security.protocol` - Protocol used to communicate with brokers.
    /// Default: `SecurityProtocol::Plaintext`.
    security_protocol: SecurityProtocol,

    /// SASL configuration (mechanism, JAAS config, credentials).
    sasl_config: SaslConfigs,

    /// SSL/TLS configuration.
    ssl_config: SslConfigs,
}

impl fmt::Debug for AdminClientConfig {
    // The typed settings, whose secrets are `Password`s rendered as
    // `[hidden]`, and the keys of the properties, never their values: they
    // also hold keys this configuration does not define, whose values may be
    // secrets, and Java never prints a raw original value.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Destructured exhaustively: a field added to the struct fails to
        // compile until it is bound here, and a bound but unrendered field is
        // an unused variable, which the lint rejects.
        let Self {
            config,
            read_keys: _,
            bootstrap_servers,
            bootstrap_controllers,
            client_dns_lookup,
            client_id,
            request_timeout_ms,
            default_api_timeout_ms,
            retries,
            retry_backoff_ms,
            retry_backoff_max_ms,
            bootstrap_resolve_timeout_ms,
            reconnect_backoff_ms,
            reconnect_backoff_max_ms,
            connections_max_idle_ms,
            send_buffer_bytes,
            receive_buffer_bytes,
            metadata_max_age_ms,
            socket_connection_setup_timeout_ms,
            socket_connection_setup_timeout_max_ms,
            metadata_recovery_strategy,
            metadata_recovery_rebootstrap_trigger_ms,
            metadata_cluster_check_enable,
            security_protocol,
            sasl_config,
            ssl_config,
        } = self;
        let originals: BTreeSet<&str> = config.originals_map().keys().map(String::as_str).collect();
        f.debug_struct("AdminClientConfig")
            .field("bootstrap_servers", bootstrap_servers)
            .field("bootstrap_controllers", bootstrap_controllers)
            .field("client_dns_lookup", client_dns_lookup)
            .field("client_id", client_id)
            .field("request_timeout_ms", request_timeout_ms)
            .field("default_api_timeout_ms", default_api_timeout_ms)
            .field("retries", retries)
            .field("retry_backoff_ms", retry_backoff_ms)
            .field("retry_backoff_max_ms", retry_backoff_max_ms)
            .field("bootstrap_resolve_timeout_ms", bootstrap_resolve_timeout_ms)
            .field("reconnect_backoff_ms", reconnect_backoff_ms)
            .field("reconnect_backoff_max_ms", reconnect_backoff_max_ms)
            .field("connections_max_idle_ms", connections_max_idle_ms)
            .field("send_buffer_bytes", send_buffer_bytes)
            .field("receive_buffer_bytes", receive_buffer_bytes)
            .field("metadata_max_age_ms", metadata_max_age_ms)
            .field("socket_connection_setup_timeout_ms", socket_connection_setup_timeout_ms)
            .field("socket_connection_setup_timeout_max_ms", socket_connection_setup_timeout_max_ms)
            .field("metadata_recovery_strategy", metadata_recovery_strategy)
            .field(
                "metadata_recovery_rebootstrap_trigger_ms",
                metadata_recovery_rebootstrap_trigger_ms,
            )
            .field("metadata_cluster_check_enable", metadata_cluster_check_enable)
            .field("security_protocol", security_protocol)
            .field("sasl_config", sasl_config)
            .field("ssl_config", ssl_config)
            .field("originals", &originals)
            .finish()
    }
}

impl PartialEq for AdminClientConfig {
    // Java's `AbstractConfig.equals`: the originals are equal.
    fn eq(&self, other: &Self) -> bool {
        self.config == other.config
    }
}

impl Eq for AdminClientConfig {}

impl Hash for AdminClientConfig {
    // Java's `AbstractConfig.hashCode`, over the originals.
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.config.hash(state);
    }
}

impl AdminClientConfig {
    /// `bootstrap.servers`
    pub const BOOTSTRAP_SERVERS_CONFIG: &'static str = "bootstrap.servers";
    /// `bootstrap.controllers` (KIP-919): a list of host/port pairs to use for
    /// establishing the initial connection to the KRaft controller quorum. This
    /// list should be in the form `host1:port1,host2:port2,...`.
    ///
    /// Set it in place of `bootstrap.servers`: the client then talks to the
    /// controllers directly, and fails at once every call the controllers
    /// cannot serve. Setting both, or neither, fails client creation, as
    /// Java's `KafkaAdminClient.determineBootstrapType` does.
    pub const BOOTSTRAP_CONTROLLERS_CONFIG: &'static str = "bootstrap.controllers";
    /// `client.dns.lookup`
    pub const CLIENT_DNS_LOOKUP_CONFIG: &'static str = CommonClientConfigs::CLIENT_DNS_LOOKUP_CONFIG;
    /// `client.id`
    pub const CLIENT_ID_CONFIG: &'static str = "client.id";
    /// `request.timeout.ms`
    pub const REQUEST_TIMEOUT_MS_CONFIG: &'static str = "request.timeout.ms";
    /// `default.api.timeout.ms`
    pub const DEFAULT_API_TIMEOUT_MS_CONFIG: &'static str = "default.api.timeout.ms";
    /// `retries`
    pub const RETRIES_CONFIG: &'static str = "retries";
    /// `retry.backoff.ms`
    pub const RETRY_BACKOFF_MS_CONFIG: &'static str = "retry.backoff.ms";
    /// `retry.backoff.max.ms`
    pub const RETRY_BACKOFF_MAX_MS_CONFIG: &'static str = "retry.backoff.max.ms";
    /// `bootstrap.resolve.timeout.ms` (KIP-909): `0` (the default) resolves
    /// `bootstrap.servers` synchronously when the client is created; a
    /// positive value resolves asynchronously, retrying for at most this long.
    pub const BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG: &'static str =
        CommonClientConfigs::BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG;
    /// `reconnect.backoff.ms`
    pub const RECONNECT_BACKOFF_MS_CONFIG: &'static str = "reconnect.backoff.ms";
    /// `reconnect.backoff.max.ms`
    pub const RECONNECT_BACKOFF_MAX_MS_CONFIG: &'static str = "reconnect.backoff.max.ms";
    /// `connections.max.idle.ms`
    pub const CONNECTIONS_MAX_IDLE_MS_CONFIG: &'static str = "connections.max.idle.ms";
    /// `metadata.max.age.ms`
    pub const METADATA_MAX_AGE_CONFIG: &'static str = "metadata.max.age.ms";
    /// `socket.connection.setup.timeout.ms`
    pub const SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG: &'static str = "socket.connection.setup.timeout.ms";
    /// `metadata.cluster.check.enable` (KIP-1242).
    ///
    /// Whether the client should send cluster and node information when
    /// connecting to a broker to enable it to check for a misrouted
    /// connection. This configuration is ignored if rebootstrapping is
    /// disabled by setting the configuration `metadata.recovery.strategy=none`.
    /// If the client is connecting to a broker older than Apache Kafka 4.4, no
    /// checking is performed and this configuration has no effect.
    pub const METADATA_CLUSTER_CHECK_ENABLE_CONFIG: &'static str =
        CommonClientConfigs::METADATA_CLUSTER_CHECK_ENABLE_CONFIG;
    /// `security.protocol`
    pub const SECURITY_PROTOCOL_CONFIG: &'static str = CommonClientConfigs::SECURITY_PROTOCOL_CONFIG;

    /// Creates a config from a property map.
    ///
    /// # Arguments
    ///
    /// - `props` - The admin client configuration properties
    ///
    /// # Errors
    ///
    /// - `Error::is_config_error` if a value fails to parse or validate, with
    ///   `ConfigDef`'s message, or if a SASL `security.protocol` has an empty
    ///   `sasl.mechanism` or one other than `PLAIN`, or if `sasl.mechanism` and
    ///   `sasl.mechanisms` name different mechanisms. Any combination of
    ///   `bootstrap.servers` and `bootstrap.controllers` is accepted here, as in
    ///   Java: exactly one of them must be set, but the client checks it when it
    ///   is created ([`AdminClient::create`](crate::admin::AdminClient::create)).
    ///
    /// WARNING: only `sasl.mechanism(s)=PLAIN`; `sasl.username` needs `sasl.password`.
    #[doc(alias = "org.apache.kafka.clients.admin.AdminClientConfig#AdminClientConfig(Map)")]
    pub fn new(props: &HashMap<String, String>) -> Result<Self, Error> {
        Self::build(string_originals(props), true)
    }

    /// The configuration of one more client given this one: the same
    /// properties, with its own record of the keys used, as [`Self::new`]
    /// leaves it. It is not `Clone`: a `*Config` holder never is.
    ///
    /// Java's `Admin.create` builds one `AdminClientConfig` and hands it to
    /// one client, which logs nothing about it. The copy therefore logs none
    /// of the warnings [`Self::new`] logs: it makes the same parse and the
    /// same reads, marking the same keys used and failing the same way, but
    /// logs neither the parse's warning that a list's duplicate values are
    /// removed, nor the post-processing's warnings (the reconnect and retry
    /// backoff, the connection setup timeout).
    ///
    /// Unlike the consumer's and producer's, an admin configuration derives
    /// no `client.id`: `KafkaAdminClient.createInternal` does, taking one
    /// number per client (`KafkaAdminClient.generateClientId`), so the copy
    /// leaves `client.id` as given.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::new`] does; this configuration's properties already
    /// passed it, so it does not in practice.
    #[cfg_attr(
        not(any(feature = "ffi", test)),
        expect(dead_code, reason = "only the C config handle copies a configuration")
    )]
    pub(crate) fn copy_for_client(&self) -> Result<Self, Error> {
        Self::build(self.config.originals_map().clone(), false)
    }

    /// Java's `AdminClientConfig(Map)`: parses `originals` and post-processes them,
    /// logging the parse's and the post-processing's warnings only when
    /// `log_warnings` is true.
    fn build(originals: ConfigMap, log_warnings: bool) -> Result<Self, Error> {
        let originals = CommonClientConfigs::pre_process_sasl_mechanisms(originals)?;
        let config = AbstractConfig::with_hooks_and_log_warnings(
            &CONFIG,
            originals,
            false,
            log_warnings,
            "AdminClientConfig",
            |originals| originals,
            // Java's `postProcessParsedConfig`.
            |config| {
                CommonClientConfigs::post_validate_sasl_mechanism_config(config)?;
                CommonClientConfigs::post_validate_supported_sasl_mechanism(config)?;
                CommonClientConfigs::post_validate_sasl_username_password(config)?;
                CommonClientConfigs::warn_disabling_exponential_backoff(config, log_warnings)?;
                Ok(CommonClientConfigs::post_process_reconnect_backoff_configs(
                    config,
                    config.parsed_values(),
                    log_warnings,
                ))
            },
        )?;
        let mut values = ValuesReader::new(&config);
        let bootstrap_servers = values.list(Self::BOOTSTRAP_SERVERS_CONFIG)?.to_vec();
        // Read, and so marked used by the client, whichever list it bootstraps
        // from, as Java's `determineBootstrapType` reads both.
        let bootstrap_controllers = values.list(Self::BOOTSTRAP_CONTROLLERS_CONFIG)?.to_vec();
        let client_dns_lookup = ClientDnsLookup::parse_config_value(values.string(Self::CLIENT_DNS_LOOKUP_CONFIG)?)?;
        let client_id = values.string(Self::CLIENT_ID_CONFIG)?.to_string();
        let request_timeout_ms = values.int(Self::REQUEST_TIMEOUT_MS_CONFIG)?;
        let default_api_timeout_ms = values.int(Self::DEFAULT_API_TIMEOUT_MS_CONFIG)?;
        let retries = values.int(Self::RETRIES_CONFIG)?;
        let retry_backoff_ms = values.long(Self::RETRY_BACKOFF_MS_CONFIG)?;
        let retry_backoff_max_ms = values.long(Self::RETRY_BACKOFF_MAX_MS_CONFIG)?;
        let bootstrap_resolve_timeout_ms = values.long(Self::BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG)?;
        let reconnect_backoff_ms = values.long(Self::RECONNECT_BACKOFF_MS_CONFIG)?;
        let reconnect_backoff_max_ms = values.long(Self::RECONNECT_BACKOFF_MAX_MS_CONFIG)?;
        let connections_max_idle_ms = values.long(Self::CONNECTIONS_MAX_IDLE_MS_CONFIG)?;
        let send_buffer_bytes = values.int(CommonClientConfigs::SEND_BUFFER_CONFIG)?;
        let receive_buffer_bytes = values.int(CommonClientConfigs::RECEIVE_BUFFER_CONFIG)?;
        let metadata_max_age_ms = values.long(Self::METADATA_MAX_AGE_CONFIG)?;
        let socket_connection_setup_timeout_ms = values.long(Self::SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG)?;
        let socket_connection_setup_timeout_max_ms =
            values.long(CommonClientConfigs::SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_CONFIG)?;
        // The validator accepted the strategy case-insensitively, as `forName`
        // reads it.
        let strategy = values.string(CommonClientConfigs::METADATA_RECOVERY_STRATEGY_CONFIG)?;
        let metadata_recovery_strategy =
            MetadataRecoveryStrategy::for_name(strategy).map_err(Error::local_illegal_argument)?;
        let metadata_recovery_rebootstrap_trigger_ms =
            values.long(CommonClientConfigs::METADATA_RECOVERY_REBOOTSTRAP_TRIGGER_MS_CONFIG)?;
        let metadata_cluster_check_enable = values.boolean(Self::METADATA_CLUSTER_CHECK_ENABLE_CONFIG)?;
        let protocol = values.string(Self::SECURITY_PROTOCOL_CONFIG)?;
        // The validator accepted `protocol` case-insensitively.
        let security_protocol = SecurityProtocol::for_name(protocol)
            .ok_or_else(|| Error::local_illegal_state(format!("Unknown security protocol {protocol}")))?;

        // The `ssl.*` and `sasl.*` keys are read by Java's channel builder only
        // for a protocol that uses them (`ChannelBuilders.clientChannelBuilder`),
        // so only then are they marked used.
        let mut ssl_values = ValuesReader::new(&config);
        let ssl_config = SslConfigs::from_values(&mut ssl_values)?;
        if matches!(security_protocol, SecurityProtocol::Ssl | SecurityProtocol::SaslSsl) {
            values.append(ssl_values);
        }
        let mut sasl_values = ValuesReader::new(&config);
        let sasl_config = SaslConfigs::from_values(&mut sasl_values)?;
        if matches!(security_protocol, SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl) {
            values.append(sasl_values);
        }
        let read_keys = values.into_read_keys();

        Ok(Self {
            config,
            read_keys,
            bootstrap_servers,
            bootstrap_controllers,
            client_dns_lookup,
            client_id,
            request_timeout_ms,
            default_api_timeout_ms,
            retries,
            retry_backoff_ms,
            retry_backoff_max_ms,
            bootstrap_resolve_timeout_ms,
            reconnect_backoff_ms,
            reconnect_backoff_max_ms,
            connections_max_idle_ms,
            send_buffer_bytes,
            receive_buffer_bytes,
            metadata_max_age_ms,
            socket_connection_setup_timeout_ms,
            socket_connection_setup_timeout_max_ms,
            metadata_recovery_strategy,
            metadata_recovery_rebootstrap_trigger_ms,
            metadata_cluster_check_enable,
            security_protocol,
            sasl_config,
            ssl_config,
        })
    }

    /// The `SHORT` configuration `key`. Reading a key marks it used
    /// ([`Self::unused`]).
    ///
    /// # Arguments
    ///
    /// - `key` - the configuration name
    ///
    /// # Returns
    ///
    /// The value, `None` for Java's `null`.
    ///
    /// # Errors
    ///
    /// - `Error::is_config_error` with Java's `Unknown configuration '<key>'`
    ///   if `key` is not a configuration this class defines.
    /// - `Error::is_local_illegal_argument_error` if `key` is a configuration
    ///   of another type, where Java's cast fails with a `ClassCastException`.
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#getShort")]
    pub fn get_short(&self, key: &str) -> Result<Option<i16>, Error> {
        self.config.get_short(key)
    }

    /// The `INT` configuration `key`. Reading a key marks it used
    /// ([`Self::unused`]).
    ///
    /// # Arguments
    ///
    /// - `key` - the configuration name
    ///
    /// # Returns
    ///
    /// The value, `None` for Java's `null`.
    ///
    /// # Errors
    ///
    /// - `Error::is_config_error` with Java's `Unknown configuration '<key>'`
    ///   if `key` is not a configuration this class defines.
    /// - `Error::is_local_illegal_argument_error` if `key` is a configuration
    ///   of another type, where Java's cast fails with a `ClassCastException`.
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#getInt")]
    pub fn get_int(&self, key: &str) -> Result<Option<i32>, Error> {
        self.config.get_int(key)
    }

    /// The `LONG` configuration `key`. Reading a key marks it used
    /// ([`Self::unused`]).
    ///
    /// # Arguments
    ///
    /// - `key` - the configuration name
    ///
    /// # Returns
    ///
    /// The value, `None` for Java's `null`.
    ///
    /// # Errors
    ///
    /// - `Error::is_config_error` with Java's `Unknown configuration '<key>'`
    ///   if `key` is not a configuration this class defines.
    /// - `Error::is_local_illegal_argument_error` if `key` is a configuration
    ///   of another type, where Java's cast fails with a `ClassCastException`.
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#getLong")]
    pub fn get_long(&self, key: &str) -> Result<Option<i64>, Error> {
        self.config.get_long(key)
    }

    /// The `DOUBLE` configuration `key`. Reading a key marks it used
    /// ([`Self::unused`]).
    ///
    /// # Arguments
    ///
    /// - `key` - the configuration name
    ///
    /// # Returns
    ///
    /// The value, `None` for Java's `null`.
    ///
    /// # Errors
    ///
    /// - `Error::is_config_error` with Java's `Unknown configuration '<key>'`
    ///   if `key` is not a configuration this class defines.
    /// - `Error::is_local_illegal_argument_error` if `key` is a configuration
    ///   of another type, where Java's cast fails with a `ClassCastException`.
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#getDouble")]
    pub fn get_double(&self, key: &str) -> Result<Option<f64>, Error> {
        self.config.get_double(key)
    }

    /// The `LIST` configuration `key`, borrowed from the parsed values.
    /// Reading a key marks it used ([`Self::unused`]).
    ///
    /// # Arguments
    ///
    /// - `key` - the configuration name
    ///
    /// # Returns
    ///
    /// The value, `None` for Java's `null`.
    ///
    /// # Errors
    ///
    /// - `Error::is_config_error` with Java's `Unknown configuration '<key>'`
    ///   if `key` is not a configuration this class defines.
    /// - `Error::is_local_illegal_argument_error` if `key` is a configuration
    ///   of another type, where Java's cast fails with a `ClassCastException`.
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#getList")]
    pub fn get_list(&self, key: &str) -> Result<Option<&[String]>, Error> {
        self.config.get_list(key)
    }

    /// The `BOOLEAN` configuration `key`. Reading a key marks it used
    /// ([`Self::unused`]).
    ///
    /// # Arguments
    ///
    /// - `key` - the configuration name
    ///
    /// # Returns
    ///
    /// The value, `None` for Java's `null`.
    ///
    /// # Errors
    ///
    /// - `Error::is_config_error` with Java's `Unknown configuration '<key>'`
    ///   if `key` is not a configuration this class defines.
    /// - `Error::is_local_illegal_argument_error` if `key` is a configuration
    ///   of another type, where Java's cast fails with a `ClassCastException`.
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#getBoolean")]
    pub fn get_boolean(&self, key: &str) -> Result<Option<bool>, Error> {
        self.config.get_boolean(key)
    }

    /// The `STRING` configuration `key`, trimmed. Reading a key marks it used
    /// ([`Self::unused`]).
    ///
    /// # Arguments
    ///
    /// - `key` - the configuration name
    ///
    /// # Returns
    ///
    /// The value, `None` for Java's `null` (also what an unset `PASSWORD` key
    /// such as `ssl.keystore.key` answers, as Java's cast of `null` succeeds).
    ///
    /// # Errors
    ///
    /// - `Error::is_config_error` with Java's `Unknown configuration '<key>'`
    ///   if `key` is not a configuration this class defines.
    /// - `Error::is_local_illegal_argument_error` if `key` is a configuration
    ///   of another type (a set `PASSWORD` key is not a `STRING`), where
    ///   Java's cast fails with a `ClassCastException`.
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#getString")]
    pub fn get_string(&self, key: &str) -> Result<Option<&str>, Error> {
        self.config.get_string(key)
    }

    /// Returns the keys of the properties this configuration was built from
    /// that were never read: through a getter, or by the client built from it.
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#unused")]
    pub fn unused(&self) -> HashSet<String> {
        self.config.unused()
    }

    /// Marks the configuration `key` used without reading it.
    ///
    /// # Arguments
    ///
    /// - `key` - the configuration name
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#ignore")]
    pub fn ignore(&self, key: &str) {
        self.config.ignore(key);
    }

    /// Info level log for any unused configurations
    // One line, `These configurations '[a, b]' were supplied but are not used
    // yet.`, and nothing when every key was used.
    #[doc(alias = "org.apache.kafka.common.config.AbstractConfig#logUnused")]
    pub fn log_unused(&self) {
        self.config.log_unused();
    }

    /// The names of the configurations this class defines.
    ///
    /// # Returns
    ///
    /// The set of configuration keys
    #[doc(alias = "org.apache.kafka.clients.admin.AdminClientConfig#configNames")]
    pub fn config_names() -> HashSet<String> {
        CONFIG.names()
    }

    /// Marks used the keys the typed settings were read from, as the client
    /// does where Java's reads them through the getters.
    pub(crate) fn mark_read_keys_used(&self) {
        for key in &self.read_keys {
            self.config.ignore(key);
        }
    }

    /// Java's `logAll()`, which Java runs when `Admin.create` builds the
    /// configuration with `doLog = true`: every parsed value at INFO.
    pub(crate) fn log_values(&self) {
        self.config.log_all("AdminClientConfig");
    }

    /// The `bootstrap.servers` list.
    pub(crate) fn bootstrap_servers(&self) -> &[String] {
        &self.bootstrap_servers
    }

    /// The `bootstrap.controllers` list (KIP-919), empty when unset.
    pub(crate) fn bootstrap_controllers(&self) -> &[String] {
        &self.bootstrap_controllers
    }

    /// `client.dns.lookup`.
    pub(crate) fn client_dns_lookup(&self) -> ClientDnsLookup {
        self.client_dns_lookup
    }

    /// The `client.id`.
    pub(crate) fn client_id(&self) -> &str {
        &self.client_id
    }

    /// `request.timeout.ms`.
    pub(crate) fn request_timeout_ms(&self) -> i32 {
        self.request_timeout_ms
    }

    /// `default.api.timeout.ms`.
    pub(crate) fn default_api_timeout_ms(&self) -> i32 {
        self.default_api_timeout_ms
    }

    /// Whether the user set `key` explicitly.
    ///
    /// Java's `config.originals().containsKey(key)`: a key is "user
    /// configured" iff it appears in the properties the configuration was
    /// built from, not merely because it has a (possibly derived) value.
    pub(crate) fn user_configured(&self, key: &str) -> bool {
        self.config.originals_map().contains_key(key)
    }

    /// `retries`.
    pub(crate) fn retries(&self) -> i32 {
        self.retries
    }

    /// `retry.backoff.ms`.
    pub(crate) fn retry_backoff_ms(&self) -> i64 {
        self.retry_backoff_ms
    }

    /// `retry.backoff.max.ms`.
    pub(crate) fn retry_backoff_max_ms(&self) -> i64 {
        self.retry_backoff_max_ms
    }

    /// `bootstrap.resolve.timeout.ms` (KIP-909): selects the client's bootstrap
    /// DNS resolution mode. `0` (the default) resolves `bootstrap.servers`
    /// synchronously when the client is created, and a resolution failure fails
    /// creation with a config error. A positive value resolves asynchronously,
    /// retrying for at most this long before every subsequent call fails with an
    /// unrecoverable
    /// [`BootstrapResolutionError`](crate::common::errors::BootstrapResolutionError);
    /// the client must then be closed and re-created. Setting a positive value
    /// enables an evolving feature whose compatibility may be broken in a minor
    /// release.
    pub(crate) fn bootstrap_resolve_timeout_ms(&self) -> i64 {
        self.bootstrap_resolve_timeout_ms
    }

    /// `reconnect.backoff.ms`.
    pub(crate) fn reconnect_backoff_ms(&self) -> i64 {
        self.reconnect_backoff_ms
    }

    /// `reconnect.backoff.max.ms`.
    pub(crate) fn reconnect_backoff_max_ms(&self) -> i64 {
        self.reconnect_backoff_max_ms
    }

    /// `connections.max.idle.ms`.
    pub(crate) fn connections_max_idle_ms(&self) -> i64 {
        self.connections_max_idle_ms
    }

    /// `send.buffer.bytes`, the socket send buffer (`-1` for the OS default).
    pub(crate) fn send_buffer_bytes(&self) -> i32 {
        self.send_buffer_bytes
    }

    /// `receive.buffer.bytes`, the socket receive buffer (`-1` for the OS
    /// default).
    pub(crate) fn receive_buffer_bytes(&self) -> i32 {
        self.receive_buffer_bytes
    }

    /// `metadata.max.age.ms`.
    pub(crate) fn metadata_max_age_ms(&self) -> i64 {
        self.metadata_max_age_ms
    }

    /// `socket.connection.setup.timeout.ms`.
    pub(crate) fn socket_connection_setup_timeout_ms(&self) -> i64 {
        self.socket_connection_setup_timeout_ms
    }

    /// `socket.connection.setup.timeout.max.ms`.
    pub(crate) fn socket_connection_setup_timeout_max_ms(&self) -> i64 {
        self.socket_connection_setup_timeout_max_ms
    }

    /// `metadata.recovery.strategy`: whether the client re-resolves
    /// `bootstrap.servers` when it cannot reach any known broker
    ///.
    pub(crate) fn metadata_recovery_strategy(&self) -> MetadataRecoveryStrategy {
        self.metadata_recovery_strategy
    }

    /// `metadata.recovery.rebootstrap.trigger.ms`: how long a metadata update
    /// may go unanswered before the client rebootstraps.
    pub(crate) fn metadata_recovery_rebootstrap_trigger_ms(&self) -> i64 {
        self.metadata_recovery_rebootstrap_trigger_ms
    }

    /// `metadata.cluster.check.enable` (KIP-1242): whether the client sends the
    /// cluster id and node id it expects in ApiVersions so the broker can detect
    /// a misrouted connection.
    ///
    /// It is passed to the `NetworkClient` as in Java
    /// (`ClientUtils.createNetworkClient`), but, also as in Java, it has no
    /// effect on the admin client: the admin's metadata updater does not
    /// override `MetadataUpdater.clusterId()` (`AdminMetadataManager.java`), so
    /// the expected cluster id is never known.
    pub(crate) fn metadata_cluster_check_enable(&self) -> bool {
        self.metadata_cluster_check_enable
    }

    /// `security.protocol`.
    pub(crate) fn security_protocol(&self) -> SecurityProtocol {
        self.security_protocol
    }

    /// SASL configuration (mechanism, JAAS config, credentials).
    pub(crate) fn sasl_config(&self) -> &SaslConfigs {
        &self.sasl_config
    }

    /// SSL/TLS configuration.
    pub(crate) fn ssl_config(&self) -> &SslConfigs {
        &self.ssl_config
    }
}

#[cfg(test)]
mod tests {
    /// `postValidateSaslMechanismConfig` runs when the config is built, so an unusable
    /// `sasl.mechanism` fails here and not later, when a channel builder is created.
    #[test]
    fn test_sasl_mechanism_is_validated_when_the_config_is_built() {
        let build = |protocol: &str, mechanism: &str| {
            let props = std::collections::HashMap::from([
                ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
                ("security.protocol".to_string(), protocol.to_string()),
                ("sasl.mechanism".to_string(), mechanism.to_string()),
            ]);
            AdminClientConfig::new(&props)
        };

        let err = build("SASL_PLAINTEXT", "SCRAM-SHA-256").expect_err("SCRAM is not implemented");
        assert!(err.is_config_error(), "must be a ConfigError: {err:?}");
        assert_eq!(
            err.message(),
            "Invalid value SCRAM-SHA-256 for configuration sasl.mechanism: only PLAIN is supported by this client"
        );

        let err = build("SASL_SSL", "").expect_err("an empty mechanism is invalid with SASL");
        assert!(err.is_config_error(), "must be a ConfigError: {err:?}");
        assert!(
            err.message().contains("mechanism must be non-null and non-empty string"),
            "got: {}",
            err.message()
        );

        build("SASL_PLAINTEXT", "PLAIN").expect("PLAIN is implemented");
        build("PLAINTEXT", "SCRAM-SHA-256").expect("the mechanism only matters with SASL");
    }

    use super::*;
    use crate::common::config::types::Password;
    use crate::common::security::jaas_context::jaas_option;

    #[test]
    fn defaults_and_required_bootstrap() {
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "a:9092, b:9092".to_string());
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.bootstrap_servers(), &["a:9092".to_string(), "b:9092".to_string()]);
        assert_eq!(config.request_timeout_ms(), 30_000);
        assert_eq!(config.default_api_timeout_ms(), 60_000);
        assert_eq!(config.retries(), i32::MAX);
        assert_eq!(config.security_protocol(), SecurityProtocol::Plaintext);
    }

    /// `bootstrap.resolve.timeout.ms` (KIP-909): `Type.LONG`, default `0`
    /// (synchronous resolution), `atLeast(0L)` since KAFKA-20939.
    #[test]
    fn bootstrap_resolve_timeout_ms() {
        assert_eq!(
            AdminClientConfig::BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG,
            "bootstrap.resolve.timeout.ms"
        );
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "a:9092".to_string());
        assert_eq!(AdminClientConfig::new(&props).unwrap().bootstrap_resolve_timeout_ms(), 0);

        props.insert("bootstrap.resolve.timeout.ms".to_string(), "3000".to_string());
        assert_eq!(AdminClientConfig::new(&props).unwrap().bootstrap_resolve_timeout_ms(), 3000);

        props.insert("bootstrap.resolve.timeout.ms".to_string(), "-1".to_string());
        assert_eq!(
            AdminClientConfig::new(&props).unwrap_err().message(),
            "Invalid value -1 for configuration bootstrap.resolve.timeout.ms: Value must be at least 0"
        );
    }

    /// `metadata.cluster.check.enable` (KIP-1242): `Type.BOOLEAN`, default
    /// `true`.
    #[test]
    fn metadata_cluster_check_enable() {
        assert_eq!(
            AdminClientConfig::METADATA_CLUSTER_CHECK_ENABLE_CONFIG,
            "metadata.cluster.check.enable"
        );
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "a:9092".to_string());
        assert!(AdminClientConfig::new(&props).unwrap().metadata_cluster_check_enable());

        props.insert("metadata.cluster.check.enable".to_string(), "false".to_string());
        assert!(!AdminClientConfig::new(&props).unwrap().metadata_cluster_check_enable());

        // `ConfigDef.parseType(BOOLEAN)` is case-insensitive.
        props.insert("metadata.cluster.check.enable".to_string(), " TRUE ".to_string());
        assert!(AdminClientConfig::new(&props).unwrap().metadata_cluster_check_enable());

        props.insert("metadata.cluster.check.enable".to_string(), "maybe".to_string());
        assert_eq!(
            AdminClientConfig::new(&props).unwrap_err().message(),
            "Invalid value maybe for configuration metadata.cluster.check.enable: Expected value to be either true or false"
        );
    }

    /// Java's `AdminClientConfig` does not require a bootstrap list: an empty
    /// map is a valid config, and `KafkaAdminClient.determineBootstrapType`
    /// rejects it when the client is created (`kafka_admin_client.rs`'s
    /// `test_missing_bootstrap_fails_creation`).
    #[test]
    fn missing_bootstrap_is_accepted_by_the_config() {
        let config = AdminClientConfig::new(&HashMap::new()).unwrap();
        assert!(config.bootstrap_servers().is_empty());
        assert!(config.bootstrap_controllers().is_empty());
    }

    /// `bootstrap.controllers` (KIP-919) is defined as Java's
    /// `AdminClientConfig.CONFIG` defines it: a `LIST`, empty by default,
    /// validated with `ValidList.anyNonDuplicateValues(true, false)`, and
    /// accepted in any combination with `bootstrap.servers`, which
    /// `KafkaAdminClient.determineBootstrapType` checks when the client is
    /// created. The client reads it whichever list it bootstraps from, so it
    /// is never reported as unused.
    #[test]
    fn bootstrap_controllers() {
        assert_eq!(AdminClientConfig::BOOTSTRAP_CONTROLLERS_CONFIG, "bootstrap.controllers");
        let props = HashMap::from([("bootstrap.controllers".to_string(), "c:9093, d:9093".to_string())]);
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.bootstrap_controllers(), ["c:9093".to_string(), "d:9093".to_string()]);
        assert!(config.bootstrap_servers().is_empty());
        config.mark_read_keys_used();
        assert!(config.unused().is_empty(), "{:?}", config.unused());

        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "a:9092".to_string()),
            ("bootstrap.controllers".to_string(), "c:9093".to_string()),
        ]);
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.bootstrap_servers(), ["a:9092".to_string()]);
        assert_eq!(config.bootstrap_controllers(), ["c:9093".to_string()]);

        for value in ["", " "] {
            let props = HashMap::from([("bootstrap.controllers".to_string(), value.to_string())]);
            assert!(
                AdminClientConfig::new(&props).unwrap().bootstrap_controllers().is_empty(),
                "{value:?}"
            );
        }
        // `ConfigDef.parseValue` removes duplicates (with a warning) before validating.
        let props = HashMap::from([("bootstrap.controllers".to_string(), "c:1,c:1".to_string())]);
        assert_eq!(
            AdminClientConfig::new(&props).unwrap().bootstrap_controllers(),
            ["c:1".to_string()]
        );

        let props = HashMap::from([("bootstrap.controllers".to_string(), "c:1,,d:1".to_string())]);
        match AdminClientConfig::new(&props) {
            Err(Error::Config(e)) => {
                assert_eq!(e.message(), "Configuration 'bootstrap.controllers' values must not be empty.")
            },
            other => panic!("Expected Config, got: {other:?}"),
        }
    }

    /// `enable.metrics.push` is not defined until KIP-714 client telemetry is
    /// implemented, so a value set for it is only reported as unused.
    #[test]
    fn enable_metrics_push_is_unused() {
        let mut props = bootstrap_props();
        props.insert("enable.metrics.push".to_string(), "true".to_string());
        let config = AdminClientConfig::new(&props).unwrap();
        config.mark_read_keys_used();
        assert_eq!(config.unused(), HashSet::from(["enable.metrics.push".to_string()]));
    }

    #[test]
    fn overrides_and_unknown_keys() {
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "a:9092".to_string());
        props.insert("client.id".to_string(), "admin-1".to_string());
        props.insert("request.timeout.ms".to_string(), "5000".to_string());
        props.insert("some.unknown.key".to_string(), "ignored".to_string());
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.client_id(), "admin-1");
        assert_eq!(config.request_timeout_ms(), 5000);
    }

    /// `client.dns.lookup` defaults to `use_all_dns_ips` and parses into the
    /// typed [`ClientDnsLookup`], as `AdminClientConfig`'s `ConfigDef` defines it.
    #[test]
    fn test_client_dns_lookup() {
        assert_eq!(AdminClientConfig::CLIENT_DNS_LOOKUP_CONFIG, "client.dns.lookup");
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "a:9092".to_string());
        assert_eq!(
            AdminClientConfig::new(&props).unwrap().client_dns_lookup(),
            ClientDnsLookup::UseAllDnsIps
        );

        props.insert(
            CommonClientConfigs::CLIENT_DNS_LOOKUP_CONFIG.to_string(),
            "resolve_canonical_bootstrap_servers_only".to_string(),
        );
        assert_eq!(
            AdminClientConfig::new(&props).unwrap().client_dns_lookup(),
            ClientDnsLookup::ResolveCanonicalBootstrapServersOnly
        );

        props.insert(CommonClientConfigs::CLIENT_DNS_LOOKUP_CONFIG.to_string(), "default".to_string());
        assert_eq!(
            AdminClientConfig::new(&props).unwrap_err().message(),
            "Invalid value default for configuration client.dns.lookup: String must be one of: \
             use_all_dns_ips, resolve_canonical_bootstrap_servers_only"
        );
    }

    #[test]
    fn invalid_numeric_value_is_error() {
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "a:9092".to_string());
        props.insert("request.timeout.ms".to_string(), "not-a-number".to_string());
        let err = AdminClientConfig::new(&props).unwrap_err();
        assert!(err.is_config_error());
        assert_eq!(
            err.message(),
            "Invalid value not-a-number for configuration request.timeout.ms: Not a number of type INT"
        );
    }

    fn bootstrap_props() -> HashMap<String, String> {
        HashMap::from([("bootstrap.servers".to_string(), "a:9092".to_string())])
    }

    /// Translated from `AdminClientConfigTest.testDefaultMetadataRecoveryStrategy`.
    #[test]
    fn test_default_metadata_recovery_strategy() {
        let config = AdminClientConfig::new(&HashMap::new()).unwrap();
        assert_eq!(
            config
                .get_string(CommonClientConfigs::METADATA_RECOVERY_STRATEGY_CONFIG)
                .unwrap(),
            Some("rebootstrap")
        );
    }

    /// Translated from `AdminClientConfigTest.testInvalidMetadataRecoveryStrategy`.
    #[test]
    fn test_invalid_metadata_recovery_strategy() {
        let props = HashMap::from([(
            CommonClientConfigs::METADATA_RECOVERY_STRATEGY_CONFIG.to_string(),
            "abc".to_string(),
        )]);
        let err = AdminClientConfig::new(&props).unwrap_err();
        assert!(err.is_config_error());
        assert!(
            err.message().contains(CommonClientConfigs::METADATA_RECOVERY_STRATEGY_CONFIG),
            "{}",
            err.message()
        );
    }

    /// The client reads the socket buffers and the metadata recovery settings
    /// (`ClientUtils.createNetworkClient`), with
    /// `AdminClientConfig`'s defaults: 128 KiB / 64 KiB buffers, `rebootstrap` and
    /// 300000 ms.
    #[test]
    fn test_network_client_settings() {
        let config = AdminClientConfig::new(&bootstrap_props()).unwrap();
        assert_eq!(config.send_buffer_bytes(), 128 * 1024);
        assert_eq!(config.receive_buffer_bytes(), 64 * 1024);
        assert_eq!(config.metadata_recovery_strategy(), MetadataRecoveryStrategy::Rebootstrap);
        assert_eq!(config.metadata_recovery_rebootstrap_trigger_ms(), 300_000);

        let mut props = bootstrap_props();
        props.insert("send.buffer.bytes".to_string(), "-1".to_string());
        props.insert("receive.buffer.bytes".to_string(), "4096".to_string());
        props.insert("metadata.recovery.strategy".to_string(), "NONE".to_string());
        props.insert("metadata.recovery.rebootstrap.trigger.ms".to_string(), "1000".to_string());
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.send_buffer_bytes(), -1);
        assert_eq!(config.receive_buffer_bytes(), 4096);
        assert_eq!(config.metadata_recovery_strategy(), MetadataRecoveryStrategy::None);
        assert_eq!(config.metadata_recovery_rebootstrap_trigger_ms(), 1000);

        // What the client reads is marked used, so `log_unused` leaves it out.
        config.mark_read_keys_used();
        assert!(config.unused().is_empty(), "{:?}", config.unused());
    }

    /// The numeric validators of Java's define chain
    ///, each value just below its bound.
    #[test]
    fn test_numeric_validators() {
        let cases = [
            ("metadata.max.age.ms", "-1", "Value must be at least 0"),
            ("send.buffer.bytes", "-2", "Value must be at least -1"),
            ("receive.buffer.bytes", "-2", "Value must be at least -1"),
            ("reconnect.backoff.ms", "-1", "Value must be at least 0"),
            ("reconnect.backoff.max.ms", "-1", "Value must be at least 0"),
            ("retry.backoff.ms", "-1", "Value must be at least 0"),
            ("retry.backoff.max.ms", "-1", "Value must be at least 0"),
            ("bootstrap.resolve.timeout.ms", "-1", "Value must be at least 0"),
            ("request.timeout.ms", "-1", "Value must be at least 0"),
            ("retries", "-1", "Value must be at least 0"),
            ("default.api.timeout.ms", "-1", "Value must be at least 0"),
            ("metrics.sample.window.ms", "-1", "Value must be at least 0"),
            ("metrics.num.samples", "0", "Value must be at least 1"),
            ("metadata.recovery.rebootstrap.trigger.ms", "-1", "Value must be at least 0"),
        ];
        for (key, value, reason) in cases {
            let mut props = bootstrap_props();
            props.insert(key.to_string(), value.to_string());
            let err = AdminClientConfig::new(&props).unwrap_err();
            assert!(err.is_config_error(), "{key}");
            assert_eq!(
                err.message(),
                format!("Invalid value {value} for configuration {key}: {reason}"),
            );
        }
        // The bounds themselves are accepted, and keys without a validator
        // take any value, as in Java.
        let mut props = bootstrap_props();
        props.insert("send.buffer.bytes".to_string(), "-1".to_string());
        props.insert("metrics.num.samples".to_string(), "1".to_string());
        props.insert("socket.connection.setup.timeout.ms".to_string(), "-5".to_string());
        props.insert("connections.max.idle.ms".to_string(), "-5".to_string());
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.socket_connection_setup_timeout_ms(), -5);
        assert_eq!(config.connections_max_idle_ms(), -5);
    }

    #[test]
    fn test_metrics_recording_level_and_recovery_strategy_values() {
        let mut props = bootstrap_props();
        props.insert("metrics.recording.level".to_string(), "info".to_string());
        assert_eq!(
            AdminClientConfig::new(&props).unwrap_err().message(),
            "Invalid value info for configuration metrics.recording.level: String must be one of: INFO, DEBUG, TRACE"
        );
        let mut props = bootstrap_props();
        props.insert("metadata.recovery.strategy".to_string(), "none".to_string());
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.get_string("metadata.recovery.strategy").unwrap(), Some("none"));
    }

    /// `AbstractConfig`'s typed getters, on the admin client's keys.
    #[test]
    fn test_typed_getters() {
        let mut props = bootstrap_props();
        props.insert("client.id".to_string(), " admin-1 ".to_string());
        props.insert("ssl.keystore.key".to_string(), "secret".to_string());
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.get_int("request.timeout.ms").unwrap(), Some(30_000));
        assert_eq!(config.get_long("metadata.max.age.ms").unwrap(), Some(300_000));
        assert_eq!(config.get_boolean("metadata.cluster.check.enable").unwrap(), Some(true));
        assert_eq!(
            config.get_boolean("enable.metrics.push").unwrap_err().message(),
            "Unknown configuration 'enable.metrics.push'"
        );
        assert_eq!(config.get_string("client.id").unwrap(), Some("admin-1"));
        assert_eq!(config.get_list("bootstrap.servers").unwrap(), Some(&["a:9092".to_string()][..]));
        assert_eq!(config.get_list("bootstrap.controllers").unwrap(), Some(&[][..]));
        assert_eq!(config.get_string("sasl.jaas.config").unwrap(), None);

        let err = config.get_int("no.such.key").unwrap_err();
        assert!(err.is_config_error());
        assert_eq!(err.message(), "Unknown configuration 'no.such.key'");
        let err = config.get_long("request.timeout.ms").unwrap_err();
        assert!(err.is_local_illegal_argument_error());
        assert_eq!(err.message(), "Configuration 'request.timeout.ms' is of type INT, not LONG");
        assert!(config.get_short("request.timeout.ms").is_err());
        assert!(config.get_double("request.timeout.ms").is_err());
        assert!(config.get_string("ssl.keystore.key").is_err());
    }

    #[test]
    fn test_config_names() {
        let names = AdminClientConfig::config_names();
        for key in [
            "bootstrap.servers",
            "bootstrap.controllers",
            "client.id",
            "metadata.recovery.strategy",
            "metadata.cluster.check.enable",
            "ssl.truststore.type",
            "sasl.mechanism",
            "ssl.cipher.suites",
        ] {
            assert!(names.contains(key), "{key}");
        }
        for key in [
            "metric.reporters",
            "security.providers",
            "config.providers",
            "enable.metrics.push",
            "ssl.keystore.password",
            "ssl.key.password",
            "ssl.truststore.password",
        ] {
            assert!(!names.contains(key), "{key}");
        }
    }

    /// A key the user reads is used; what the client reads it marks used
    /// when it is built, and an undefined key is never used.
    #[test]
    fn test_unused_and_ignore() {
        let mut props = bootstrap_props();
        props.insert("request.timeout.ms".to_string(), "5000".to_string());
        props.insert("metrics.num.samples".to_string(), "3".to_string());
        props.insert("some.unknown.key".to_string(), "x".to_string());
        props.insert("ssl.keystore.location".to_string(), "/k".to_string());
        let config = AdminClientConfig::new(&props).unwrap();
        let all: HashSet<String> = props.keys().cloned().collect();
        assert_eq!(config.unused(), all);

        config.get_int("request.timeout.ms").unwrap();
        config.ignore("some.unknown.key");
        assert_eq!(
            config.unused(),
            HashSet::from([
                "bootstrap.servers".to_string(),
                "metrics.num.samples".to_string(),
                "ssl.keystore.location".to_string(),
            ])
        );

        // The client reads `bootstrap.servers`; the `ssl.*` keys only for an
        // SSL protocol, and `metrics.num.samples` not at all.
        config.mark_read_keys_used();
        assert_eq!(
            config.unused(),
            HashSet::from(["metrics.num.samples".to_string(), "ssl.keystore.location".to_string()])
        );
        // A copy for one more client has its own used set, as each client
        // built from one C handle does.
        assert_eq!(config.copy_for_client().unwrap().unused(), all);

        props.insert("security.protocol".to_string(), "SSL".to_string());
        props.insert("ssl.keystore.password".to_string(), "p".to_string());
        props.insert("ssl.keystore.type".to_string(), "JKS".to_string());
        let ssl = AdminClientConfig::new(&props).unwrap();
        ssl.mark_read_keys_used();
        // `ssl.keystore.password` is not defined (`SslConfigs` module docs), so
        // it stays unused under TLS too.
        assert_eq!(
            ssl.unused(),
            HashSet::from([
                "metrics.num.samples".to_string(),
                "some.unknown.key".to_string(),
                "ssl.keystore.password".to_string(),
            ])
        );
    }

    /// `new` logs each configuration warning once (the parse's duplicate
    /// values and the post-processing's); a copy for one more client logs none of them,
    /// as Java's client logs nothing about the config it is given, but makes
    /// the same reads, so it equals `new`'s and its used set is `new`'s.
    #[test]
    fn test_copy_for_client_logs_no_configuration_warning() {
        use log::Level;

        use crate::test_log_capture::capture_logs;

        let props: HashMap<String, String> = [
            (AdminClientConfig::BOOTSTRAP_SERVERS_CONFIG, "localhost:9092,localhost:9092"),
            (AdminClientConfig::RETRY_BACKOFF_MS_CONFIG, "2000"),
            (AdminClientConfig::RETRY_BACKOFF_MAX_MS_CONFIG, "1000"),
            (AdminClientConfig::RECONNECT_BACKOFF_MS_CONFIG, "100"),
            (AdminClientConfig::SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, "40000"),
            (CommonClientConfigs::SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_CONFIG, "30000"),
            ("some.unknown.key", "x"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
        let (config, new_lines) = capture_logs(|| AdminClientConfig::new(&props).unwrap());
        let warnings = |lines: &[(Level, String)]| {
            lines
                .iter()
                .filter(|(level, _)| *level == Level::Warn)
                .map(|(_, line)| line.split(' ').take(3).collect::<Vec<_>>().join(" "))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            warnings(&new_lines),
            [
                "Configuration key \"bootstrap.servers\"",
                "Configuration 'retry.backoff.ms' with",
                "Configuration 'socket.connection.setup.timeout.ms' with",
                "Disabling exponential reconnect",
            ],
            "{new_lines:?}"
        );
        let (copy, copy_lines) = capture_logs(|| config.copy_for_client().unwrap());
        assert!(copy_lines.is_empty(), "{copy_lines:?}");
        assert_eq!(copy, config);
        assert_eq!(copy.bootstrap_servers(), ["localhost:9092".to_string()]);
        let new_unused = config.unused();
        assert_eq!(copy.unused(), new_unused);
        copy.mark_read_keys_used();
        assert_eq!(copy.unused(), HashSet::from(["some.unknown.key".to_string()]));
        // The copy's used set is its own.
        assert_eq!(config.unused(), new_unused);
    }

    /// Java's `AbstractConfig.equals` / `hashCode`: equal originals.
    #[test]
    fn test_equals_and_hash() {
        use std::collections::hash_map::DefaultHasher;
        let hash = |c: &AdminClientConfig| {
            let mut h = DefaultHasher::new();
            c.hash(&mut h);
            h.finish()
        };
        let a = AdminClientConfig::new(&bootstrap_props()).unwrap();
        let b = AdminClientConfig::new(&bootstrap_props()).unwrap();
        b.get_int("retries").unwrap();
        assert_eq!(a, b);
        assert_eq!(hash(&a), hash(&b));
        let mut props = bootstrap_props();
        props.insert("retries".to_string(), "3".to_string());
        let c = AdminClientConfig::new(&props).unwrap();
        assert_ne!(a, c);
    }

    /// Translated from `ProducerConfigTest.testInvalidSecurityProtocol`, adapted
    /// to `AdminClientConfig`.
    #[test]
    fn test_invalid_security_protocol() {
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "localhost:9092".to_string());
        props.insert("security.protocol".to_string(), "abc".to_string());
        let err = AdminClientConfig::new(&props).unwrap_err();
        let msg = format!("{}", err);
        assert!(
            msg.contains("security.protocol"),
            "Error message should contain config key, got: {}",
            msg
        );
    }

    /// Translated from `ProducerConfigTest.testCaseInsensitiveSecurityProtocol`,
    /// adapted to `AdminClientConfig`.
    #[test]
    fn test_case_insensitive_security_protocol() {
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "localhost:9092".to_string());
        props.insert("security.protocol".to_string(), "sasl_ssl".to_string());
        // Only `PLAIN` is accepted under a SASL protocol (`post_validate_supported_sasl_mechanism`).
        props.insert("sasl.mechanism".to_string(), "PLAIN".to_string());
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.security_protocol(), SecurityProtocol::SaslSsl);
    }

    #[test]
    fn test_sasl_config_from_properties() {
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "localhost:9092".to_string());
        props.insert("sasl.mechanism".to_string(), "PLAIN".to_string());
        props.insert(
            "sasl.jaas.config".to_string(),
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"alice\" password=\"secret\";"
                .to_string(),
        );
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(config.sasl_config().mechanism, "PLAIN");
        assert!(
            jaas_option(config.sasl_config(), "username").as_deref() == Some("alice"),
            "the JAAS username option"
        );
        assert!(
            jaas_option(config.sasl_config(), "password").as_deref() == Some("secret"),
            "the JAAS password option"
        );
    }

    /// Rust-only (`CommonClientConfigs::pre_process_sasl_mechanisms`):
    /// `sasl.mechanisms`, librdkafka's name for `sasl.mechanism`, is read as
    /// that key. The two may name one mechanism, not two.
    #[test]
    fn test_sasl_mechanisms_is_read_as_sasl_mechanism() {
        let build = |extra: &[(&str, &str)]| {
            let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9092".to_string())]);
            for (k, v) in extra {
                props.insert((*k).to_string(), (*v).to_string());
            }
            AdminClientConfig::new(&props)
        };
        let protocol = ("security.protocol", "SASL_SSL");
        let (user, pass) = (("sasl.username", "alice"), ("sasl.password", "wonderland"));

        // The alias alone names the mechanism, and is not an unused key.
        let config = build(&[protocol, ("sasl.mechanisms", "PLAIN"), user, pass]).unwrap();
        assert_eq!(jaas_option(config.sasl_config(), "username").as_deref(), Some("alice"));
        config.mark_read_keys_used();
        assert!(config.unused().is_empty(), "{:?}", config.unused());
        // A copy for one more client is built from the resolved properties.
        config.copy_for_client().unwrap();

        // Both names, one mechanism.
        build(&[
            protocol,
            ("sasl.mechanism", "PLAIN"),
            ("sasl.mechanisms", " PLAIN "),
            user,
            pass,
        ])
        .unwrap();

        // The alias is checked as the key is.
        let error = build(&[protocol, ("sasl.mechanisms", "SCRAM-SHA-256")]).unwrap_err();
        assert_eq!(
            error.to_string(),
            "ConfigError: Invalid value SCRAM-SHA-256 for configuration sasl.mechanism: only PLAIN is supported by \
             this client"
        );

        // Two mechanisms.
        let error = build(&[
            protocol,
            ("sasl.mechanism", "PLAIN"),
            ("sasl.mechanisms", "SCRAM-SHA-256"),
        ])
        .unwrap_err();
        assert!(error.is_config_error(), "{error:?}");
        assert_eq!(
            error.to_string(),
            "ConfigError: sasl.mechanism and sasl.mechanisms cannot name different mechanisms"
        );
    }

    /// Rust-only: `sasl.username` and `sasl.password`, librdkafka's keys, are
    /// the credentials `sasl.jaas.config` holds in Java's form. Both set, they
    /// reach the login module; one alone, or either next to
    /// `sasl.jaas.config`, fails the build; without SASL they are unused.
    #[test]
    fn test_sasl_username_and_password() {
        let build = |extra: &[(&str, &str)]| {
            let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9092".to_string())]);
            for (k, v) in extra {
                props.insert((*k).to_string(), (*v).to_string());
            }
            AdminClientConfig::new(&props)
        };
        let (user, pass) = (("sasl.username", "alice"), ("sasl.password", "wonderland"));
        let sasl = [("security.protocol", "SASL_SSL"), ("sasl.mechanism", "PLAIN")];

        let config = build(&[sasl[0], sasl[1], user, pass]).unwrap();
        assert_eq!(jaas_option(config.sasl_config(), "username").as_deref(), Some("alice"));
        assert_eq!(jaas_option(config.sasl_config(), "password").as_deref(), Some("wonderland"));
        config.mark_read_keys_used();
        assert!(config.unused().is_empty(), "{:?}", config.unused());

        for alone in [user, pass] {
            let error = build(&[sasl[0], sasl[1], alone]).unwrap_err();
            assert!(error.is_config_error(), "{error:?}");
            assert_eq!(error.to_string(), "ConfigError: sasl.username and sasl.password must be set");
        }

        let jaas = (
            "sasl.jaas.config",
            "org.apache.kafka.common.security.plain.PlainLoginModule required;",
        );
        let error = build(&[sasl[0], sasl[1], jaas, user, pass]).unwrap_err();
        assert!(error.is_config_error(), "{error:?}");
        assert_eq!(
            error.to_string(),
            "ConfigError: sasl.username and sasl.password cannot be set together with sasl.jaas.config"
        );

        // Without a SASL protocol nothing reads the keys.
        let config = build(&[user]).unwrap();
        config.mark_read_keys_used();
        assert_eq!(HashSet::from(["sasl.username".to_string()]), config.unused());
    }

    /// Rust-only (`CommonClientConfigs::post_validate_supported_sasl_mechanism`):
    /// a SASL `security.protocol` needs `sasl.mechanism=PLAIN`; any other
    /// mechanism, the `GSSAPI` default included, fails the build with
    /// `LocalUnsupportedOperationError`, while an empty one keeps Java's
    /// `ConfigError`. Under `PLAINTEXT` the mechanism is inert, as in Java.
    #[test]
    fn test_unsupported_sasl_mechanism_rejected() {
        let jaas = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\";";
        let build = |extra: &[(&str, &str)]| {
            let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9092".to_string())]);
            for (k, v) in extra {
                props.insert((*k).to_string(), (*v).to_string());
            }
            AdminClientConfig::new(&props)
        };

        let err = build(&[
            ("security.protocol", "SASL_PLAINTEXT"),
            ("sasl.mechanism", "SCRAM-SHA-256"),
            ("sasl.jaas.config", jaas),
        ])
        .unwrap_err();
        assert!(err.is_config_error(), "{err:?}");
        assert_eq!(
            err.to_string(),
            "ConfigError: Invalid value SCRAM-SHA-256 for configuration sasl.mechanism: only PLAIN is supported by \
             this client"
        );

        // The default mechanism is Java's `GSSAPI`.
        let err = build(&[("security.protocol", "SASL_SSL")]).unwrap_err();
        assert!(err.is_config_error(), "{err:?}");
        assert_eq!(
            err.to_string(),
            "ConfigError: Invalid value GSSAPI for configuration sasl.mechanism: only PLAIN is supported by this client"
        );

        // Case-sensitive, as Java's mechanism names are.
        let err = build(&[("security.protocol", "SASL_PLAINTEXT"), ("sasl.mechanism", "plain")]).unwrap_err();
        assert!(err.is_config_error(), "{err:?}");

        build(&[("security.protocol", "PLAINTEXT")]).unwrap();
        build(&[
            ("security.protocol", "SASL_PLAINTEXT"),
            ("sasl.mechanism", "PLAIN"),
            ("sasl.jaas.config", jaas),
        ])
        .unwrap();

        // An empty mechanism fails Java's check first.
        let err = build(&[("security.protocol", "SASL_PLAINTEXT"), ("sasl.mechanism", "")]).unwrap_err();
        assert!(err.is_config_error(), "{err:?}");
        assert_eq!(
            err.to_string(),
            "ConfigError: Invalid value null for configuration sasl.mechanism: When the security.protocol \
             configuration enables SASL, mechanism must be non-null and non-empty string."
        );
    }

    #[test]
    fn test_ssl_config_from_properties() {
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "localhost:9092".to_string());
        props.insert("ssl.truststore.location".to_string(), "/path/to/truststore.pem".to_string());
        props.insert("ssl.keystore.location".to_string(), "/path/to/keystore.pem".to_string());
        props.insert("ssl.endpoint.identification.algorithm".to_string(), String::new());
        let config = AdminClientConfig::new(&props).unwrap();
        assert_eq!(
            config.ssl_config().truststore_location.as_deref(),
            Some("/path/to/truststore.pem")
        );
        assert_eq!(config.ssl_config().keystore_location.as_deref(), Some("/path/to/keystore.pem"));
        assert_eq!(config.ssl_config().endpoint_identification_algorithm, "");
    }

    /// `bootstrap.servers` is a `Type.LIST`: `ConfigDef.parseType` trims the
    /// value and splits it on `\\s*,\\s*`, so whitespace around the commas
    /// and at the ends never reaches `ClientUtils.parseAndValidateAddresses`
    /// (which does not trim, and rejects it).
    #[test]
    fn test_bootstrap_servers_list_parsing() {
        for value in [
            "localhost:1,localhost:2",
            "localhost:1, localhost:2",
            " localhost:1 ,localhost:2 ",
        ] {
            let props = HashMap::from([("bootstrap.servers".to_string(), value.to_string())]);
            let config = AdminClientConfig::new(&props).unwrap();
            assert_eq!(
                config.bootstrap_servers(),
                ["localhost:1".to_string(), "localhost:2".to_string()],
                "{value:?}"
            );
            let addresses = crate::ClientUtils::parse_and_validate_addresses(
                config.bootstrap_servers(),
                config.client_dns_lookup(),
            )
            .unwrap();
            assert_eq!(addresses.len(), 2, "{value:?}");
        }
    }

    /// `bootstrap.servers` is validated with Java's
    /// `ValidList.anyNonDuplicateValues(true, false)`: an empty
    /// element is rejected with `ConfigDef`'s exact message and duplicates are removed
    /// (single-message `ConfigException`, no `Invalid value` prefix).
    #[test]
    fn test_bootstrap_servers_valid_list() {
        let error_message = |value: &str| {
            let props = HashMap::from([("bootstrap.servers".to_string(), value.to_string())]);
            match AdminClientConfig::new(&props) {
                Err(Error::Config(e)) => e.message().to_string(),
                other => panic!("expected a ConfigError for {value:?}, got {other:?}"),
            }
        };
        for value in ["localhost:9092,,localhost:9093", "a:1, ,b:1", "a:1,"] {
            assert_eq!(
                error_message(value),
                "Configuration 'bootstrap.servers' values must not be empty.",
                "{value:?}"
            );
        }
        // `ConfigDef.parseValue` removes duplicates (with a warning) before validating.
        let props = HashMap::from([("bootstrap.servers".to_string(), "a:1,a:1".to_string())]);
        assert_eq!(AdminClientConfig::new(&props).unwrap().bootstrap_servers(), ["a:1".to_string()]);
        assert_eq!(
            error_message(",,"),
            "Configuration 'bootstrap.servers' values must not be empty."
        );
        // Admin allows an empty list (`isEmptyAllowed = true`), so the
        // ValidList message never appears and the configuration builds;
        // `KafkaAdminClient.determineBootstrapType` rejects the missing
        // bootstrap list when the client is created.
        for value in ["", "  "] {
            let props = HashMap::from([("bootstrap.servers".to_string(), value.to_string())]);
            assert!(
                AdminClientConfig::new(&props).unwrap().bootstrap_servers().is_empty(),
                "{value:?}"
            );
        }
        let props = HashMap::from([("bootstrap.servers".to_string(), "a:1,b:1".to_string())]);
        assert_eq!(
            AdminClientConfig::new(&props).unwrap().bootstrap_servers(),
            ["a:1".to_string(), "b:1".to_string()]
        );
    }

    /// `{:?}` of a config built from every `Type.PASSWORD` key the client
    /// parses (`sasl.jaas.config`, `sasl.username`, `sasl.password` and the
    /// three SSL keys) renders none of their values. The derived `Debug` is
    /// safe because the embedded `SaslConfigs` and `SslConfigs` hold those
    /// values as `Password`s; `sasl.username` and `sasl.password` have no
    /// typed field, and `SaslConfigs` prints its `sasl.*` values as a count.
    /// The three SSL password keys this client does not define render as key
    /// names only.
    #[test]
    fn test_debug_redacts_password_configs() {
        let secrets = [
            (
                "sasl.jaas.config",
                "org.apache.kafka.common.security.plain.PlainLoginModule required \
                 username=\"jaas-user\" password=\"jaas-S3cr3t\";",
            ),
            ("ssl.truststore.certificates", "TRUSTSTORE-CERTIFICATES-PEM"),
            ("ssl.keystore.key", "KEYSTORE-KEY-PEM"),
            ("ssl.keystore.certificate.chain", "KEYSTORE-CERTIFICATE-CHAIN-PEM"),
        ];
        // Not defined (`SslConfigs` module docs), so held only in the originals.
        let undefined = [
            ("ssl.truststore.password", "truststore-S3cr3t"),
            ("ssl.keystore.password", "keystore-S3cr3t"),
            ("ssl.key.password", "key-S3cr3t"),
        ];
        // `PASSWORD`s with no typed field, so they add no `[hidden]`.
        let flat = [("sasl.username", "flat-user"), ("sasl.password", "flat-S3cr3t")];
        let mut props: HashMap<String, String> = secrets
            .iter()
            .chain(&undefined)
            .chain(&flat)
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        props.insert("bootstrap.servers".to_string(), "visible-host:9092".to_string());
        props.insert("client.id".to_string(), "visible-admin".to_string());
        props.insert("sasl.mechanism".to_string(), "PLAIN".to_string());
        props.insert("ssl.truststore.location".to_string(), "/visible/truststore.pem".to_string());
        let config = AdminClientConfig::new(&props).unwrap();

        // The secrets did reach the config; they are only hidden from `Debug`.
        assert!(
            jaas_option(config.sasl_config(), "password").as_deref() == Some("jaas-S3cr3t"),
            "the JAAS password option"
        );
        assert_eq!(
            config.ssl_config().keystore_key.as_ref().map(Password::value),
            Some("KEYSTORE-KEY-PEM")
        );

        for rendered in [format!("{config:?}"), format!("{config:#?}")] {
            for (key, value) in secrets.iter().chain(&undefined).chain(&flat) {
                assert!(!rendered.contains(value), "{key} leaked: {rendered}");
            }
            for fragment in [
                "jaas-S3cr3t",
                "jaas-user",
                "flat-user",
                "PlainLoginModule",
                "S3cr3t",
                "-PEM",
            ] {
                assert!(!rendered.contains(fragment), "{fragment:?} leaked: {rendered}");
            }
            assert_eq!(rendered.matches(Password::HIDDEN).count(), secrets.len(), "{rendered}");
            for visible in [
                "visible-host:9092",
                "visible-admin",
                "\"PLAIN\"",
                "/visible/truststore.pem",
            ] {
                assert!(rendered.contains(visible), "{visible} missing: {rendered}");
            }
        }
    }
}
