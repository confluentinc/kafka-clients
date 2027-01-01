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

//! Factory for creating the appropriate `ChannelBuilder` based on `SecurityProtocol`.
//!
//! Translated from `org.apache.kafka.common.network.ChannelBuilders.clientChannelBuilder()`
//! and the private `create()` method (Java).
//!
//! In Java, `ChannelBuilders` switches on `SecurityProtocol` to instantiate the
//! correct builder, then configures it. In Rust the plaintext and SSL builders
//! take typed config structs in their constructors; the SASL builder keeps
//! Java's separate `configure()` step, which acquires the login.
//!
//! Excluded Java code:
//! - `channelBuilderConfigs()` -- Java's config extraction from `AbstractConfig` is not applicable
//! - `serverChannelBuilder()` -- server-side, out of scope
//! - `createPrincipalBuilder()` -- server-side, out of scope
//! - `requireNonNullMode()` -- replaced by Rust exhaustive match

use std::collections::HashMap;
use std::io;

use crate::common::Error;
use crate::common::config::{SaslConfigs, SslConfigs};
use crate::common::network::ChannelBuilder;
use crate::common::network::ListenerName;
use crate::common::network::PlaintextChannelBuilder;
use crate::common::network::SaslChannelBuilder;
#[cfg(feature = "rustls")]
use crate::common::network::SslChannelBuilder;
use crate::common::security::JaasContext;
use crate::common::security::auth::SecurityProtocol;
#[cfg(feature = "rustls")]
use crate::common::security::ssl::SslFactory;
use crate::common::utils::internals::LogContext;

/// Translates the Java static-utility class `org.apache.kafka.common.network.ChannelBuilders`,
/// which has no instance state, so it becomes a unit struct hosting its
/// statics as associated items.
#[non_exhaustive]
#[doc(alias = "org.apache.kafka.common.network.ChannelBuilders")]
pub struct ChannelBuilders;

impl ChannelBuilders {
    /// Creates a client-side `ChannelBuilder` for the given security protocol.
    ///
    /// Translated from `ChannelBuilders.clientChannelBuilder()` (Java). Under a
    /// SASL protocol the client's JAAS context is loaded first, before the
    /// builder and its `SslFactory` exist, as in Java's `create`.
    ///
    /// # Arguments
    ///
    /// * `security_protocol` - The security protocol to use
    /// * `ssl_config` - Required for `SSL` and `SASL_SSL` protocols
    /// * `sasl_config` - Required for `SASL_PLAINTEXT` and `SASL_SSL` protocols
    /// * `listener_name` - Optional listener name (server-side only, `None` for clients)
    /// * `client_id` - The Kafka client ID
    /// * `log_context` - Contextual log prefix
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_argument_error` if `sasl.jaas.config` is
    ///   malformed or not set, from `JaasContext::load_client_context`, as in
    ///   Java.
    /// - `Error::is_kafka_error` if the client's login fails, such as "No
    ///   LoginModule found for <name>" for a login module this client does
    ///   not have.
    /// - `Error::is_config_error`, with the message "Failed to create channel
    ///   builder: " and the cause, if a required config is missing for the
    ///   protocol, the TLS settings are invalid, or the SASL settings cannot
    ///   be used.
    #[doc(alias = "org.apache.kafka.common.network.ChannelBuilders#clientChannelBuilder")]
    pub fn client_channel_builder(
        security_protocol: SecurityProtocol,
        ssl_config: Option<&SslConfigs>,
        sasl_config: Option<&SaslConfigs>,
        listener_name: Option<ListenerName>,
        client_id: &str,
        log_context: LogContext,
    ) -> Result<Box<dyn ChannelBuilder>, Error> {
        match security_protocol {
            SecurityProtocol::Plaintext => Ok(Box::new(PlaintextChannelBuilder::new(listener_name))),
            #[cfg(feature = "rustls")]
            SecurityProtocol::Ssl => {
                let ssl_config = ssl_config
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "SSL protocol requires ssl_config"))
                    .map_err(Self::channel_builder_error)?;
                let ssl_factory = SslFactory::new(ssl_config).map_err(Self::channel_builder_error)?;
                Ok(Box::new(SslChannelBuilder::new(ssl_factory, listener_name)))
            },
            SecurityProtocol::SaslPlaintext => {
                let sasl_config = sasl_config
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "SASL_PLAINTEXT protocol requires sasl_config")
                    })
                    .map_err(Self::channel_builder_error)?;
                let jaas_contexts = Self::client_jaas_contexts(sasl_config)?;
                let mut builder = SaslChannelBuilder::new(
                    SecurityProtocol::SaslPlaintext,
                    jaas_contexts,
                    &sasl_config.mechanism,
                    listener_name,
                    client_id,
                    log_context,
                )
                .map_err(Self::channel_builder_error)?;
                builder.configure(sasl_config, None)?;
                Ok(Box::new(builder))
            },
            #[cfg(feature = "rustls")]
            SecurityProtocol::SaslSsl => {
                let ssl_config = ssl_config
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "SASL_SSL protocol requires ssl_config"))
                    .map_err(Self::channel_builder_error)?;
                let sasl_config = sasl_config
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "SASL_SSL protocol requires sasl_config")
                    })
                    .map_err(Self::channel_builder_error)?;
                let jaas_contexts = Self::client_jaas_contexts(sasl_config)?;
                let mut builder = SaslChannelBuilder::new(
                    SecurityProtocol::SaslSsl,
                    jaas_contexts,
                    &sasl_config.mechanism,
                    listener_name,
                    client_id,
                    log_context,
                )
                .map_err(Self::channel_builder_error)?;
                builder.configure(sasl_config, Some(ssl_config))?;
                Ok(Box::new(builder))
            },
            #[cfg(not(feature = "rustls"))]
            SecurityProtocol::Ssl | SecurityProtocol::SaslSsl => {
                let _ = ssl_config;
                Err(Self::channel_builder_error(Self::tls_disabled_error(security_protocol)))
            },
        }
    }

    /// The JAAS contexts of a client's SASL channel builder: the client context,
    /// keyed by the client's mechanism, as Java's `create` builds them.
    fn client_jaas_contexts(sasl_config: &SaslConfigs) -> Result<HashMap<String, JaasContext>, Error> {
        let jaas_context = JaasContext::load_client_context(sasl_config)?;
        Ok(HashMap::from([(sasl_config.mechanism.clone(), jaas_context)]))
    }

    /// A failure to build the channel builder other than a JAAS or login
    /// error: a `ConfigError` "Failed to create channel builder: <cause>".
    ///
    /// Java's reachable failure here is `SslFactory.configure` throwing
    /// `ConfigException` (`org.apache.kafka.common.security.ssl.SslFactory#configure`),
    /// inside the `KafkaException` hierarchy, so the class is a
    /// `ConfigError` rather than an `IllegalArgumentError`. The missing-config
    /// errors cannot be reached from a client config, which always supplies
    /// both sub-configs, and the SASL builder's unsupported-mechanism error
    /// has no Java counterpart here.
    pub(crate) fn channel_builder_error(error: io::Error) -> Error {
        Error::config_message(format!("Failed to create channel builder: {error}"))
    }

    /// The error a TLS security protocol fails with on a client built without
    /// the `rustls` feature.
    #[cfg(not(feature = "rustls"))]
    pub(crate) fn tls_disabled_error(security_protocol: SecurityProtocol) -> io::Error {
        io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "Security protocol {} is not available: the client was built without the `rustls` feature",
                security_protocol.name()
            ),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::config::types::Password;

    fn sasl_config(jaas: Option<&str>) -> SaslConfigs {
        SaslConfigs {
            mechanism: "PLAIN".to_string(),
            jaas_config: jaas.map(Password::new),
            ..SaslConfigs::default()
        }
    }

    fn plain_sasl_config() -> SaslConfigs {
        sasl_config(Some(
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"alice\" password=\"secret\";",
        ))
    }

    #[test]
    fn test_plaintext_builder() {
        let result = ChannelBuilders::client_channel_builder(
            SecurityProtocol::Plaintext,
            None,
            None,
            None,
            "test",
            LogContext::empty(),
        );
        assert!(result.is_ok(), "Plaintext should not require any configs");
    }

    #[cfg(feature = "rustls")]
    #[test]
    fn test_ssl_builder() {
        let ssl_config = SslConfigs::default();
        let result = ChannelBuilders::client_channel_builder(
            SecurityProtocol::Ssl,
            Some(&ssl_config),
            None,
            None,
            "test",
            LogContext::empty(),
        );
        assert!(result.is_ok(), "SSL with valid config should succeed");
    }

    #[cfg(feature = "rustls")]
    #[test]
    fn test_ssl_missing_config() {
        let result = ChannelBuilders::client_channel_builder(
            SecurityProtocol::Ssl,
            None,
            None,
            None,
            "test",
            LogContext::empty(),
        );
        let err = result.err().expect("Should return an error");
        assert!(
            err.to_string().contains("ssl_config"),
            "Error should mention ssl_config: {}",
            err
        );
    }

    #[test]
    fn test_sasl_plaintext_builder() {
        let sasl_config = plain_sasl_config();
        let result = ChannelBuilders::client_channel_builder(
            SecurityProtocol::SaslPlaintext,
            None,
            Some(&sasl_config),
            None,
            "test",
            LogContext::empty(),
        );
        assert!(result.is_ok(), "SASL_PLAINTEXT with valid config should succeed");
    }

    #[cfg(feature = "rustls")]
    #[test]
    fn test_sasl_ssl_builder() {
        let ssl_config = SslConfigs::default();
        let sasl_config = plain_sasl_config();
        let result = ChannelBuilders::client_channel_builder(
            SecurityProtocol::SaslSsl,
            Some(&ssl_config),
            Some(&sasl_config),
            None,
            "test",
            LogContext::empty(),
        );
        assert!(result.is_ok(), "SASL_SSL with both configs should succeed");
    }

    #[cfg(feature = "rustls")]
    #[test]
    fn test_sasl_ssl_missing_ssl_config() {
        let sasl_config = plain_sasl_config();
        let result = ChannelBuilders::client_channel_builder(
            SecurityProtocol::SaslSsl,
            None,
            Some(&sasl_config),
            None,
            "test",
            LogContext::empty(),
        );
        let err = result.err().expect("Should return an error");
        assert!(
            err.to_string().contains("ssl_config"),
            "Error should mention ssl_config: {}",
            err
        );
    }

    #[test]
    fn test_sasl_plaintext_missing_sasl_config() {
        let result = ChannelBuilders::client_channel_builder(
            SecurityProtocol::SaslPlaintext,
            None,
            None,
            None,
            "test",
            LogContext::empty(),
        );
        let err = result.err().expect("Should return an error");
        assert!(
            err.to_string().contains("sasl_config"),
            "Error should mention sasl_config: {}",
            err
        );
    }

    #[cfg(not(feature = "rustls"))]
    #[test]
    fn test_tls_protocols_need_rustls() {
        let ssl_config = SslConfigs::default();
        let sasl_config = plain_sasl_config();
        for (protocol, name) in [(SecurityProtocol::Ssl, "SSL"), (SecurityProtocol::SaslSsl, "SASL_SSL")] {
            let err = ChannelBuilders::client_channel_builder(
                protocol,
                Some(&ssl_config),
                Some(&sasl_config),
                None,
                "test",
                LogContext::empty(),
            )
            .err()
            .expect("TLS needs the rustls feature");
            assert!(err.is_config_error(), "{err:?}");
            assert_eq!(
                err.message(),
                format!(
                    "Failed to create channel builder: Security protocol {name} is not available: the client was \
                     built without the `rustls` feature"
                )
            );
        }
    }

    /// A JAAS error keeps Java's class, `IllegalArgumentException`, and its
    /// message, unwrapped.
    #[test]
    fn test_jaas_errors_keep_their_class() {
        let cases = [
            (
                None,
                "Could not find a 'KafkaClient' entry in the JAAS configuration. System property \
                 'java.security.auth.login.config' is not set",
            ),
            (Some(""), "Login module not specified in JAAS config"),
            (
                Some("PlainLoginModule required username=\"alice\" password=\"secret\""),
                "JAAS config entry not terminated by semi-colon",
            ),
        ];
        for (jaas, message) in cases {
            let err = ChannelBuilders::client_channel_builder(
                SecurityProtocol::SaslPlaintext,
                None,
                Some(&sasl_config(jaas)),
                None,
                "test",
                LogContext::empty(),
            )
            .err()
            .expect("JAAS error");
            assert!(err.is_local_illegal_argument_error(), "{err:?}");
            assert_eq!(err.message(), message);
        }
    }

    /// The JAAS context is loaded before the `SslFactory` is built, as in
    /// Java, so a bad JAAS string is reported before a bad TLS setting.
    #[cfg(feature = "rustls")]
    #[test]
    fn test_jaas_error_is_reported_before_tls_error() {
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "unused:9092".to_string()),
            ("ssl.truststore.location".to_string(), "/nonexistent/truststore.pem".to_string()),
        ]);
        let admin_config = crate::admin::AdminClientConfig::new(&props).unwrap();
        let ssl_config = admin_config.ssl_config();
        let err = ChannelBuilders::client_channel_builder(
            SecurityProtocol::SaslSsl,
            Some(ssl_config),
            Some(&sasl_config(Some("x"))),
            None,
            "test",
            LogContext::empty(),
        )
        .err()
        .expect("JAAS error");
        assert_eq!(err.message(), "Login module control flag not specified in JAAS config");

        let err = ChannelBuilders::client_channel_builder(
            SecurityProtocol::SaslSsl,
            Some(ssl_config),
            Some(&plain_sasl_config()),
            None,
            "test",
            LogContext::empty(),
        )
        .err()
        .expect("TLS error");
        assert!(err.is_config_error(), "{err:?}");
        assert!(err.message().starts_with("Failed to create channel builder: "), "{err:?}");
    }
}
