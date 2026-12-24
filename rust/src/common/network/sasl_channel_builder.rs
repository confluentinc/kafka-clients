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

//! SASL channel builder that creates channels with SASL authentication.
//!
//! Translated from `org.apache.kafka.common.network.SaslChannelBuilder`.
//!
//! In Java, `SaslChannelBuilder` creates a `KafkaChannel` with either a
//! `PlaintextTransportLayer` (for `SASL_PLAINTEXT`) or `SslTransportLayer`
//! (for `SASL_SSL`), paired with a `SaslClientAuthenticator`.
//!
//! Only the client side is translated: the broker's callback handlers,
//! Kerberos short names and re-authentication limits are not. `configure`
//! creates the client's callback handler and acquires its login through
//! `LoginManager`, which the connections' authenticators read; `close`
//! releases it.

use super::AuthenticatorCreator;
use super::ChannelBuilder;
use super::ChannelBuilders;
use super::ChannelMetadataRegistry;
use super::KafkaChannel;
use super::ListenerName;
use super::PlaintextTransportLayer;
#[cfg(feature = "rustls")]
use super::SslTransportLayer;
use super::authentication_io_error;

use crate::common::Error;
use crate::common::config::config_def::ParsedValue;
use crate::common::config::{SaslConfigs, SslConfigs};
use crate::common::network::Authenticator;
use crate::common::security::JaasContext;
use crate::common::security::auth::{AuthenticateCallbackHandler, SecurityProtocol};
use crate::common::security::authenticator::{
    LoginClass, LoginManager, SaslClientAuthenticator, SaslClientCallbackHandler,
};
use crate::common::security::jdk::Subject;
#[cfg(feature = "rustls")]
use crate::common::security::ssl::SslFactory;
use crate::common::utils::SystemTime;
use crate::common::utils::internals::LogContext;
use crate::kafka_warn;

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::Arc;

use tokio::net::TcpStream;

/// Without the `rustls` feature there is no `SslFactory`: the uninhabited
/// stand-in keeps the `ssl_factory` field, which can then only be `None`.
#[cfg(not(feature = "rustls"))]
type SslFactory = std::convert::Infallible;

/// SASL channel builder that creates channels with SASL authentication.
///
/// For `SASL_PLAINTEXT`, creates a `PlaintextTransportLayer` paired with a
/// `SaslClientAuthenticator`.
/// For `SASL_SSL`, creates an `SslTransportLayer` paired with a
/// `SaslClientAuthenticator`.
///
/// Translated from `org.apache.kafka.common.network.SaslChannelBuilder`.
#[doc(alias = "org.apache.kafka.common.network.SaslChannelBuilder")]
pub struct SaslChannelBuilder {
    /// The security protocol (SASL_PLAINTEXT or SASL_SSL).
    security_protocol: SecurityProtocol,
    /// The JAAS context of each mechanism; a client has one, for its own.
    jaas_contexts: HashMap<String, JaasContext>,
    /// The login of each mechanism, acquired by `configure`.
    login_managers: HashMap<String, Arc<LoginManager>>,
    /// The subject of each mechanism's login.
    subjects: HashMap<String, Subject>,
    /// The client's SASL mechanism (Java's `clientSaslMechanism`).
    client_sasl_mechanism: String,
    /// The callback handler of each mechanism.
    sasl_callback_handlers: HashMap<String, Arc<dyn AuthenticateCallbackHandler>>,
    /// The client's `sasl.*` configuration, set by `configure`.
    configs: Arc<BTreeMap<String, Option<ParsedValue>>>,
    /// SSL factory for SASL_SSL connections, built by `configure`.
    ssl_factory: Option<SslFactory>,
    /// The listener name, if any (server-side only).
    #[expect(dead_code)]
    listener_name: Option<ListenerName>,
    /// The Kafka client ID for request headers.
    client_id: String,
    /// Contextual log prefix forwarded to the authenticator.
    log_context: LogContext,
}

impl std::fmt::Debug for SaslChannelBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaslChannelBuilder")
            .field("security_protocol", &self.security_protocol)
            .field("client_sasl_mechanism", &self.client_sasl_mechanism)
            .field("login_managers", &self.login_managers.len())
            .field("ssl_factory", &self.ssl_factory.is_some())
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl SaslChannelBuilder {
    /// Creates a new `SaslChannelBuilder`, to be configured with
    /// [`Self::configure`].
    ///
    /// # Arguments
    ///
    /// * `security_protocol` - Must be `SASL_PLAINTEXT` or `SASL_SSL`
    /// * `jaas_contexts` - The JAAS login context of each mechanism; a client
    ///   has one, for its own mechanism
    /// * `client_sasl_mechanism` - The client's SASL mechanism
    /// * `listener_name` - The listener name (server-side only, `None` for clients)
    /// * `client_id` - The Kafka client ID
    /// * `log_context` - Contextual log prefix
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The security protocol is not `SASL_PLAINTEXT` or `SASL_SSL`
    /// - The SASL mechanism is not `PLAIN`
    /// - `SASL_SSL` is requested but the client was built without the
    ///   `rustls` feature
    #[doc(alias = "org.apache.kafka.common.network.SaslChannelBuilder#SaslChannelBuilder")]
    pub fn new(
        security_protocol: SecurityProtocol,
        jaas_contexts: HashMap<String, JaasContext>,
        client_sasl_mechanism: &str,
        listener_name: Option<ListenerName>,
        client_id: &str,
        log_context: LogContext,
    ) -> io::Result<Self> {
        // Validate security protocol
        if security_protocol != SecurityProtocol::SaslPlaintext && security_protocol != SecurityProtocol::SaslSsl {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "SaslChannelBuilder requires SASL_PLAINTEXT or SASL_SSL, got {:?}",
                    security_protocol
                ),
            ));
        }
        #[cfg(not(feature = "rustls"))]
        if security_protocol == SecurityProtocol::SaslSsl {
            return Err(super::ChannelBuilders::tls_disabled_error(security_protocol));
        }

        // Only PLAIN has a SASL client. Refuse the other mechanisms before any
        // login, rather than fail each connection.
        if client_sasl_mechanism != SaslConfigs::PLAIN_MECHANISM {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "SASL mechanism '{client_sasl_mechanism}' is not supported by this client: only {} is \
                     implemented",
                    SaslConfigs::PLAIN_MECHANISM
                ),
            ));
        }

        Ok(Self {
            security_protocol,
            jaas_contexts,
            login_managers: HashMap::new(),
            subjects: HashMap::new(),
            client_sasl_mechanism: client_sasl_mechanism.to_owned(),
            sasl_callback_handlers: HashMap::new(),
            configs: Arc::new(BTreeMap::new()),
            ssl_factory: None,
            listener_name,
            client_id: client_id.to_string(),
            log_context,
        })
    }

    /// Configures the builder: creates and configures the client's callback
    /// handler, acquires the login of each JAAS context, then, for
    /// `SASL_SSL`, builds the `SslFactory`. On a failure the logins already
    /// acquired are released.
    ///
    /// # Arguments
    ///
    /// * `configs` - The client's `sasl.*` configuration
    /// * `ssl_config` - The client's TLS configuration, required for `SASL_SSL`
    ///
    /// # Errors
    ///
    /// - `Error::is_kafka_error`: a login failed, such as "No LoginModule found
    ///   for <name>" for a module this client does not have;
    /// - `Error::is_config_error`: "Failed to create channel builder: " and
    ///   the cause, when the TLS settings cannot be used.
    #[doc(alias = "org.apache.kafka.common.network.SaslChannelBuilder#configure")]
    pub fn configure(&mut self, configs: &SaslConfigs, ssl_config: Option<&SslConfigs>) -> Result<(), Error> {
        let result = self.configure_impl(configs, ssl_config);
        if result.is_err() {
            self.close();
        }
        result
    }

    fn configure_impl(&mut self, configs: &SaslConfigs, ssl_config: Option<&SslConfigs>) -> Result<(), Error> {
        self.configs = Arc::new(configs.configs.clone());
        let mut callback_handler = self.create_client_callback_handler();
        let mechanism = self.client_sasl_mechanism.clone();
        let entries = self
            .jaas_contexts
            .get(&mechanism)
            .map(JaasContext::configuration_entries)
            .unwrap_or(&[]);
        callback_handler.configure(configs, &mechanism, entries);
        self.sasl_callback_handlers.insert(mechanism, Arc::from(callback_handler));

        let default_login_class = self.default_login_class();
        let mechanisms: Vec<String> = self.jaas_contexts.keys().cloned().collect();
        for mechanism in mechanisms {
            let jaas_context = &self.jaas_contexts[&mechanism];
            let login_manager =
                LoginManager::acquire_login_manager(jaas_context, &mechanism, default_login_class.clone(), configs)?;
            let subject = login_manager.subject();
            self.login_managers.insert(mechanism.clone(), login_manager);
            self.subjects.insert(mechanism, subject);
        }
        if self.security_protocol == SecurityProtocol::SaslSsl {
            // Disable SSL client authentication as we are using SASL authentication
            self.ssl_factory = Some(Self::ssl_factory(ssl_config).map_err(ChannelBuilders::channel_builder_error)?);
        }
        Ok(())
    }

    #[cfg(feature = "rustls")]
    fn ssl_factory(ssl_config: Option<&SslConfigs>) -> io::Result<SslFactory> {
        let ssl_config =
            ssl_config.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "SASL_SSL requires an SslFactory"))?;
        SslFactory::new(ssl_config)
    }

    /// Unreachable: `new` rejects `SASL_SSL` without the `rustls` feature.
    #[cfg(not(feature = "rustls"))]
    fn ssl_factory(_ssl_config: Option<&SslConfigs>) -> io::Result<SslFactory> {
        Err(super::ChannelBuilders::tls_disabled_error(SecurityProtocol::SaslSsl))
    }

    /// Releases the logins, closes the callback handlers and the
    /// `SslFactory`. Calling it again does nothing more: the logins are
    /// released once.
    #[doc(alias = "org.apache.kafka.common.network.SaslChannelBuilder#close")]
    pub fn close(&mut self) {
        for (_, login_manager) in self.login_managers.drain() {
            if let Err(error) = login_manager.release() {
                kafka_warn!(self.log_context, "Failed to release the login: {}", error);
            }
        }
        for handler in self.sasl_callback_handlers.values() {
            handler.close();
        }
        // The `SslFactory` holds no resource to close.
    }

    /// The logins, by mechanism. Package private for testing in Java.
    #[cfg(test)]
    fn login_managers(&self) -> &HashMap<String, Arc<LoginManager>> {
        &self.login_managers
    }

    /// The default login class: `DefaultLogin`. Java's `KerberosLogin` for a
    /// GSSAPI context and `OAuthBearerRefreshingLogin` for OAUTHBEARER come
    /// with their mechanisms.
    #[doc(alias = "org.apache.kafka.common.network.SaslChannelBuilder#defaultLoginClass")]
    fn default_login_class(&self) -> LoginClass {
        LoginClass::DefaultLogin
    }

    /// Java creates the class `sasl.client.callback.handler.class` names, else
    /// the mechanism's default. A configuration never takes a class here
    /// (CLAUDE.md §2), so it is always the default.
    #[doc(alias = "org.apache.kafka.common.network.SaslChannelBuilder#createClientCallbackHandler")]
    fn create_client_callback_handler(&self) -> Box<dyn AuthenticateCallbackHandler> {
        self.client_callback_handler_class()
    }

    /// The default client callback handler: `SaslClientCallbackHandler`. Java's
    /// `KerberosClientCallbackHandler` for GSSAPI and
    /// `OAuthBearerSaslClientCallbackHandler` for OAUTHBEARER come with their
    /// mechanisms.
    #[doc(alias = "org.apache.kafka.common.network.SaslChannelBuilder#clientCallbackHandlerClass")]
    fn client_callback_handler_class(&self) -> Box<dyn AuthenticateCallbackHandler> {
        Box::new(SaslClientCallbackHandler::default())
    }

    /// The TLS transport of a `SASL_SSL` channel.
    #[cfg(feature = "rustls")]
    fn ssl_transport_layer(
        &self,
        stream: TcpStream,
        peer_host: &str,
    ) -> io::Result<Box<dyn crate::common::network::TransportLayer>> {
        let Some(ssl_factory) = self.ssl_factory.as_ref() else {
            return Err(io::Error::other(Error::local_illegal_state(
                "SaslChannelBuilder is not configured",
            )));
        };
        let domain = SslFactory::create_server_name(peer_host)?;
        let conn = rustls::ClientConnection::new(Arc::clone(ssl_factory.client_config()), domain.clone())
            .map_err(|e| io::Error::other(format!("Failed to construct TLS client connection: {e}")))?;
        Ok(Box::new(SslTransportLayer::new(stream, conn, domain)))
    }

    /// Unreachable: `new` rejects `SASL_SSL` without the `rustls` feature.
    #[cfg(not(feature = "rustls"))]
    fn ssl_transport_layer(
        &self,
        _stream: TcpStream,
        _peer_host: &str,
    ) -> io::Result<Box<dyn crate::common::network::TransportLayer>> {
        Err(super::ChannelBuilders::tls_disabled_error(self.security_protocol))
    }

    /// Java wraps a failure to build the channel in a `KafkaException(Throwable)`,
    /// whose message is the cause's `toString()`.
    fn build_channel_error(error: io::Error) -> io::Error {
        let kind = error.kind();
        match error.into_inner().map(|inner| inner.downcast::<Error>()) {
            Some(Ok(cause)) => io::Error::new(kind, Error::kafka_message_source(cause.to_string(), *cause)),
            Some(Err(inner)) => io::Error::new(kind, inner),
            None => io::Error::from(kind),
        }
    }
}

impl ChannelBuilder for SaslChannelBuilder {
    #[doc(alias = "org.apache.kafka.common.network.SaslChannelBuilder#buildChannel")]
    fn build_channel(
        &self,
        id: &str,
        stream: TcpStream,
        peer_host: &str,
        max_receive_size: i32,
        metadata_registry: Box<dyn ChannelMetadataRegistry>,
    ) -> io::Result<KafkaChannel> {
        let (Some(login_manager), Some(callback_handler), Some(subject)) = (
            self.login_managers.get(&self.client_sasl_mechanism),
            self.sasl_callback_handlers.get(&self.client_sasl_mechanism),
            self.subjects.get(&self.client_sasl_mechanism),
        ) else {
            return Err(io::Error::other(Error::local_illegal_state(
                "SaslChannelBuilder is not configured",
            )));
        };
        let transport_layer: Box<dyn crate::common::network::TransportLayer> =
            if self.security_protocol == SecurityProtocol::SaslSsl {
                self.ssl_transport_layer(stream, peer_host)?
            } else {
                Box::new(PlaintextTransportLayer::new(stream))
            };

        let configs = Arc::clone(&self.configs);
        let callback_handler = Arc::clone(callback_handler);
        let subject = subject.clone();
        let service_principal = login_manager.service_name();
        let id_owned = id.to_owned();
        let server_host = peer_host.to_owned();
        let mechanism = self.client_sasl_mechanism.clone();
        let client_id = self.client_id.clone();
        let log_context = self.log_context.clone();
        let authenticator_creator: AuthenticatorCreator = Box::new(move || {
            SaslClientAuthenticator::new(
                Arc::clone(&configs),
                Arc::clone(&callback_handler),
                &id_owned,
                subject.clone(),
                &service_principal,
                &server_host,
                &mechanism,
                &client_id,
                // Java passes the client's `Time`. The selector's clock, against
                // which the channel checks the re-authentication time this
                // computes, is `SystemTime` too, and every `SystemTime` shares
                // one monotonic origin.
                Arc::new(SystemTime),
                log_context.clone(),
            )
            .map(|authenticator| Box::new(authenticator) as Box<dyn Authenticator>)
            .map_err(authentication_io_error)
        });

        KafkaChannel::new(id, transport_layer, authenticator_creator, max_receive_size, metadata_registry)
            .map_err(Self::build_channel_error)
    }

    fn close(&mut self) {
        SaslChannelBuilder::close(self);
    }
}

impl Drop for SaslChannelBuilder {
    /// Releases the logins of a builder dropped without `close`: one a client
    /// constructor built before it failed, or one dropped with its network
    /// client. A consumer or an admin client dropped without `close()` keeps
    /// its background task, and so its builder and login, as an unclosed Java
    /// client keeps its login.
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::AdminClientConfig;
    use crate::common::config::types::Password;
    use crate::common::network::DefaultChannelMetadataRegistry;

    // Not translated from `SaslChannelBuilderTest`:
    // - `testNativeGssapiCredentials`: a broker-side GSSAPI channel builder
    //   with `sun.security.jgss.native`; this client has neither a server mode
    //   nor GSSAPI.
    // - In `testClientChannelBuilderWithBrokerConfigs`, the GSSAPI,
    //   OAUTHBEARER and SCRAM-SHA-256 builders: `new` refuses a mechanism this
    //   client has no SASL client for (`test_unsupported_sasl_mechanism_is_rejected`).

    /// A `sasl.*` configuration with `mechanism` and the `sasl.jaas.config`
    /// value `jaas`.
    fn sasl_config(mechanism: &str, jaas: &str) -> SaslConfigs {
        SaslConfigs {
            mechanism: mechanism.to_string(),
            jaas_config: Some(Password::new(jaas)),
            ..SaslConfigs::default()
        }
    }

    fn plain_jaas(options: &str) -> String {
        format!("org.apache.kafka.common.security.plain.PlainLoginModule required {options};")
    }

    /// A PLAIN configuration whose user name is `user`. Each test uses its own
    /// user, so it acquires its own login: the logins are shared process-wide.
    fn plain_config(user: &str) -> SaslConfigs {
        sasl_config("PLAIN", &plain_jaas(&format!("username=\"{user}\" password=\"made-up\"")))
    }

    /// The JAAS contexts `ChannelBuilders::client_channel_builder` hands over:
    /// the client context, keyed by the client's mechanism.
    fn jaas_contexts(config: &SaslConfigs) -> HashMap<String, JaasContext> {
        HashMap::from([(config.mechanism.clone(), JaasContext::load_client_context(config).unwrap())])
    }

    /// Java's `createChannelBuilder`: a client builder, not configured.
    fn create_channel_builder(
        security_protocol: SecurityProtocol,
        config: &SaslConfigs,
    ) -> io::Result<SaslChannelBuilder> {
        SaslChannelBuilder::new(
            security_protocol,
            jaas_contexts(config),
            &config.mechanism,
            None,
            "test-client",
            LogContext::empty(),
        )
    }

    /// A configured builder.
    fn configured(security_protocol: SecurityProtocol, config: &SaslConfigs) -> SaslChannelBuilder {
        let mut builder = create_channel_builder(security_protocol, config).unwrap();
        #[cfg(feature = "rustls")]
        let ssl_config = SslConfigs::default();
        #[cfg(feature = "rustls")]
        let ssl_config = Some(&ssl_config);
        #[cfg(not(feature = "rustls"))]
        let ssl_config = None;
        builder.configure(config, ssl_config).unwrap();
        builder
    }

    async fn connected_stream() -> (tokio::net::TcpListener, TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        (listener, stream)
    }

    #[test]
    fn test_close_before_configure_is_idempotent() {
        let mut builder =
            create_channel_builder(SecurityProtocol::SaslPlaintext, &plain_config("scb-close-before")).unwrap();
        builder.close();
        assert!(builder.login_managers().is_empty());
        builder.close();
        assert!(builder.login_managers().is_empty());
    }

    #[test]
    fn test_close_after_config_is_idempotent() {
        let config = plain_config("scb-close-after");
        let mut builder = configured(SecurityProtocol::SaslPlaintext, &config);
        let login_manager = Arc::clone(builder.login_managers().get("PLAIN").expect("the PLAIN login"));
        builder.close();
        assert!(builder.login_managers().is_empty());
        builder.close();
        assert!(builder.login_managers().is_empty());
        // The builder released its one reference, once.
        assert_eq!(
            login_manager.release().unwrap_err().message(),
            format!("release() called on disposed {login_manager}")
        );
    }

    /// Dropping a configured builder releases its login, as `close` does.
    #[test]
    fn test_drop_releases_the_login() {
        let config = plain_config("scb-drop");
        let builder = configured(SecurityProtocol::SaslPlaintext, &config);
        let login_manager = Arc::clone(&builder.login_managers()["PLAIN"]);
        drop(builder);
        assert!(login_manager.release().is_err(), "the builder released its reference");
    }

    #[cfg(feature = "rustls")]
    #[test]
    fn test_login_manager_released_if_configure_returns_an_error() {
        // Use invalid config so that an error is returned
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "unused:9092".to_string()),
            ("ssl.truststore.location".to_string(), "/nonexistent/truststore.pem".to_string()),
            ("sasl.mechanism".to_string(), "PLAIN".to_string()),
            (
                "sasl.jaas.config".to_string(),
                plain_jaas("username=\"scb-released\" password=\"made-up\""),
            ),
        ]);
        let admin_config = AdminClientConfig::new(&props).unwrap();
        let config = admin_config.sasl_config();
        // A reference of the test's own, to see the builder's come and go.
        let login_manager = LoginManager::acquire_login_manager(
            &jaas_contexts(config)["PLAIN"],
            "PLAIN",
            LoginClass::DefaultLogin,
            config,
        )
        .unwrap();

        let mut builder = create_channel_builder(SecurityProtocol::SaslSsl, config).unwrap();
        let error = builder.configure(config, Some(admin_config.ssl_config())).unwrap_err();
        assert!(error.is_config_error(), "{error:?}");
        assert!(error.message().starts_with("Failed to create channel builder: "), "{error:?}");
        assert!(builder.login_managers().is_empty());
        builder.close();
        assert!(builder.login_managers().is_empty());

        // The builder acquired and released one reference: the test's is the last.
        login_manager.release().unwrap();
        assert!(login_manager.release().is_err());
    }

    /// Verify that unparsed broker configs don't break clients. This is to
    /// ensure that clients created by brokers are not broken if broker configs
    /// are passed to clients.
    #[test]
    fn test_client_channel_builder_with_broker_configs() {
        let mut props = HashMap::from([
            ("bootstrap.servers".to_string(), "unused:9092".to_string()),
            ("sasl.kerberos.service.name".to_string(), "kafka".to_string()),
            ("sasl.mechanism".to_string(), "PLAIN".to_string()),
            (
                "sasl.jaas.config".to_string(),
                plain_jaas("username=\"scb-broker-configs\" password=\"made-up\""),
            ),
        ]);
        // `BrokerSecurityConfigs`' `*_CONFIG` keys.
        for key in [
            "principal.builder.class",
            "ssl.principal.mapping.rules",
            "sasl.kerberos.principal.to.local.rules",
            "ssl.client.auth",
            "sasl.enabled.mechanisms",
            "sasl.server.callback.handler.class",
            "connections.max.reauth.ms",
            "sasl.server.max.receive.size",
            "ssl.allow.dn.changes",
            "ssl.allow.san.changes",
            "sasl.mechanism.inter.broker.protocol",
            "org.apache.kafka.sasl.oauthbearer.allowed.urls",
            "org.apache.kafka.sasl.oauthbearer.allowed.files",
        ] {
            props.insert(key.to_string(), "somevalue".to_string());
        }
        let admin_config = AdminClientConfig::new(&props).unwrap();
        let config = admin_config.sasl_config();

        let mut plain_builder = create_channel_builder(SecurityProtocol::SaslPlaintext, config).unwrap();
        plain_builder.configure(config, None).unwrap();

        #[cfg(feature = "rustls")]
        {
            let mut sasl_ssl_builder = create_channel_builder(SecurityProtocol::SaslSsl, config).unwrap();
            sasl_ssl_builder.configure(config, Some(admin_config.ssl_config())).unwrap();
        }
    }

    /// Build channel with SASL_PLAINTEXT creates a channel that is not ready.
    #[tokio::test]
    async fn test_build_channel_sasl_plaintext() {
        let (_listener, stream) = connected_stream().await;
        let builder = configured(SecurityProtocol::SaslPlaintext, &plain_config("scb-build-plaintext"));
        let channel = builder
            .build_channel(
                "test-0",
                stream,
                "broker1",
                1024 * 1024,
                Box::new(DefaultChannelMetadataRegistry::new()),
            )
            .unwrap();

        // Channel should not be ready because SASL authentication hasn't happened
        assert!(!channel.ready());
        assert_eq!(channel.id(), "test-0");
    }

    /// Build channel with SASL_SSL creates a channel with SSL transport.
    #[cfg(feature = "rustls")]
    #[tokio::test]
    async fn test_build_channel_sasl_ssl() {
        let (_listener, stream) = connected_stream().await;
        let builder = configured(SecurityProtocol::SaslSsl, &plain_config("scb-build-ssl"));
        let channel = builder
            .build_channel(
                "test-0",
                stream,
                "localhost",
                1024 * 1024,
                Box::new(DefaultChannelMetadataRegistry::new()),
            )
            .unwrap();

        // Channel should not be ready because neither TLS handshake nor SASL auth happened
        assert!(!channel.ready());
        assert_eq!(channel.id(), "test-0");
    }

    /// The error chain of an `io::Error` holding an `Error`: the error, then
    /// each source.
    fn chain(error: &io::Error) -> Vec<String> {
        let error = error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<Error>())
            .expect("an Error");
        let mut chain = vec![error.to_string()];
        let mut source = std::error::Error::source(error);
        while let Some(cause) = source {
            chain.push(cause.to_string());
            source = cause.source();
        }
        chain
    }

    /// Missing PLAIN credentials do not fail the builder: as in Java, the
    /// login succeeds, and each connection fails while its authenticator is
    /// created, with Java's chain under the `KafkaException` `buildChannel`
    /// wraps it in.
    #[tokio::test]
    async fn test_missing_credentials_fail_each_channel() {
        let cases = [
            (
                plain_jaas("password=\"made-up\""),
                vec!["PLAIN: authorization ID and password must be specified"],
            ),
            (
                plain_jaas("username=\"scb-no-password\""),
                vec![
                    "Cannot get userid/password",
                    "Could not login: the client is being asked for a password, but the Kafka client \
                     code does not currently support obtaining a password from the user.",
                ],
            ),
        ];
        for (jaas, root) in cases {
            let builder = configured(SecurityProtocol::SaslPlaintext, &sasl_config("PLAIN", &jaas));
            let (_listener, stream) = connected_stream().await;
            let Err(error) =
                builder.build_channel("0", stream, "broker1", 1024, Box::new(DefaultChannelMetadataRegistry::new()))
            else {
                panic!("the channel's authenticator cannot be created");
            };
            let mut expected = vec![
                "SaslAuthenticationError: Failed to configure SaslClientAuthenticator".to_string(),
                "SaslAuthenticationError: Failed to configure SaslClientAuthenticator".to_string(),
                "SaslAuthenticationError: Failed to create SaslClient with mechanism PLAIN".to_string(),
            ];
            expected.extend(root.iter().map(|message| message.to_string()));
            let chain = chain(&error);
            assert_eq!(chain, expected);
            for link in chain {
                assert!(
                    !link.contains("made-up") && !link.contains("scb-no-password"),
                    "a credential was printed"
                );
            }
        }
    }

    /// A builder that was not configured has no login to build a channel with.
    #[tokio::test]
    async fn test_build_channel_before_configure_fails() {
        let builder =
            create_channel_builder(SecurityProtocol::SaslPlaintext, &plain_config("scb-not-configured")).unwrap();
        let (_listener, stream) = connected_stream().await;
        let Err(error) =
            builder.build_channel("0", stream, "broker1", 1024, Box::new(DefaultChannelMetadataRegistry::new()))
        else {
            panic!("not configured");
        };
        assert_eq!(
            error.to_string(),
            "LocalIllegalStateError: SaslChannelBuilder is not configured"
        );
    }

    /// Invalid security protocol should return an error.
    #[test]
    fn test_invalid_security_protocol() {
        let result = create_channel_builder(SecurityProtocol::Plaintext, &plain_config("scb-protocol"));
        assert!(result.unwrap_err().to_string().contains("SASL_PLAINTEXT or SASL_SSL"));
    }

    /// Regression test: the authenticator only implements PLAIN, so any other
    /// `sasl.mechanism` (including the `GSSAPI` default) must be rejected up
    /// front instead of sending the cleartext PLAIN token under a SCRAM, GSSAPI
    /// or OAUTHBEARER handshake.
    #[test]
    fn test_unsupported_sasl_mechanism_is_rejected() {
        for mechanism in ["SCRAM-SHA-256", "SCRAM-SHA-512", "GSSAPI", "OAUTHBEARER", "plain", ""] {
            let config = sasl_config(mechanism, &plain_jaas("username=\"alice\" password=\"alice-secret\""));
            let message = create_channel_builder(SecurityProtocol::SaslPlaintext, &config)
                .err()
                .unwrap_or_else(|| panic!("{mechanism:?} must be rejected"))
                .to_string();
            assert_eq!(
                format!("SASL mechanism '{mechanism}' is not supported by this client: only PLAIN is implemented"),
                message
            );
            assert!(!message.contains("alice-secret"));
        }
    }

    /// The default `sasl.mechanism` is `GSSAPI` (as in Java), so a config that
    /// forgets `sasl.mechanism=PLAIN` fails instead of leaking its password.
    #[cfg(feature = "rustls")]
    #[test]
    fn test_default_sasl_mechanism_is_rejected() {
        let config = SaslConfigs {
            jaas_config: Some(Password::new(plain_jaas("username=\"alice\" password=\"alice-secret\""))),
            ..SaslConfigs::default()
        };
        let result = create_channel_builder(SecurityProtocol::SaslSsl, &config);
        assert!(result.err().unwrap().to_string().contains("'GSSAPI' is not supported"));
    }

    /// Without the `rustls` feature `SASL_SSL` is refused when the builder is
    /// created, before its credentials are read.
    #[cfg(not(feature = "rustls"))]
    #[test]
    fn test_sasl_ssl_needs_rustls() {
        let err = create_channel_builder(SecurityProtocol::SaslSsl, &plain_config("scb-no-rustls"))
            .expect_err("SASL_SSL needs the rustls feature");
        assert_eq!(io::ErrorKind::Unsupported, err.kind());
        assert_eq!(
            "Security protocol SASL_SSL is not available: the client was built without the `rustls` feature",
            err.to_string()
        );
    }

    /// `{:?}` of a configured builder holding credentials renders neither the
    /// password nor the JAAS string: the hand-written `Debug` lists only the
    /// non-secret fields.
    #[test]
    fn test_debug_hides_credentials() {
        let jaas = plain_jaas("username=\"jaas-user\" password=\"jaas-S3cr3t\"");
        let config = sasl_config("PLAIN", &jaas);
        let mut builder = SaslChannelBuilder::new(
            SecurityProtocol::SaslPlaintext,
            jaas_contexts(&config),
            "PLAIN",
            None,
            "visible-client",
            LogContext::empty(),
        )
        .unwrap();
        builder.configure(&config, None).unwrap();

        for rendered in [format!("{builder:?}"), format!("{builder:#?}")] {
            for secret in [jaas.as_str(), "jaas-S3cr3t", "jaas-user", "PlainLoginModule", "S3cr3t"] {
                assert!(!rendered.contains(secret), "the builder's Debug printed a credential");
            }
            assert!(rendered.contains("\"PLAIN\""), "{rendered}");
            assert!(rendered.contains("\"visible-client\""), "{rendered}");
        }
    }
}
