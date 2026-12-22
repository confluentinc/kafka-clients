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

//! SASL configuration for Kafka connections.
//!
//! Translated from `org.apache.kafka.common.config.SaslConfigs`.
//!
//! In Java this class has 40+ constants, most for Kerberos and OAuth (out of
//! scope for the current milestone). For SASL PLAIN we only need a minimal
//! subset.
//!
//! `sasl.mechanism` keeps Java's definition and its `GSSAPI` default, but PLAIN
//! is the only mechanism this client implements: under a SASL
//! `security.protocol` the client configurations reject any other value when
//! they are built (`CommonClientConfigs::post_validate_supported_sasl_mechanism`),
//! so `sasl.mechanism=PLAIN` must be set explicitly.
//!
//! **Excluded Java constants (out of scope):**
//! - All `SASL_KERBEROS_*` — Kerberos not supported
//! - All `SASL_OAUTHBEARER_*` — OAuth not supported
//! - All `SASL_LOGIN_REFRESH_*` — Token refresh not supported
//! - `SASL_CLIENT_CALLBACK_HANDLER_CLASS` — No pluggable callback handlers
//! - `SASL_LOGIN_CLASS` — No pluggable login implementations

use crate::common::Error;
use std::collections::BTreeMap;
use std::fmt;

use crate::common::config::abstract_config::ValuesReader;
use crate::common::config::config_def::{
    CaseInsensitiveValidString, ConfigDef, DefaultValue, Importance, ParsedValue, Range, Type, ValidList,
};
use crate::common::config::types::Password;

// ---------------------------------------------------------------------------
// Config key constants (matching Java SaslConfigs constant values)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// SaslConfigs value fields
// ---------------------------------------------------------------------------

impl SaslConfigs {
    /// Config key: `sasl.mechanism`.
    ///
    /// SASL mechanism used for client connections. This may be any mechanism for
    /// which a security provider is available. GSSAPI is the default mechanism.
    pub const SASL_MECHANISM: &str = "sasl.mechanism";

    /// Config key: `sasl.jaas.config`.
    ///
    /// JAAS login context parameters for SASL connections in the format used by
    /// JAAS configuration files.
    ///
    /// The login module is named by its Rust module path written with dots,
    /// `common.security.plain.PlainLoginModule`. Java's class name, which starts
    /// with `org.apache.kafka.`, is rejected: "No LoginModule found for `<name>`".
    pub const SASL_JAAS_CONFIG: &str = "sasl.jaas.config";

    /// The GSSAPI (Kerberos) mechanism name.
    pub const GSSAPI_MECHANISM: &str = "GSSAPI";

    /// The PLAIN mechanism name, the only one the client authenticator implements.
    pub(crate) const PLAIN_MECHANISM: &str = "PLAIN";

    /// Default SASL mechanism (matches Java `DEFAULT_SASL_MECHANISM`).
    pub const DEFAULT_SASL_MECHANISM: &str = Self::GSSAPI_MECHANISM;
}

/// SASL configuration for Kafka connections.
///
/// The Java class
/// hosts only the `sasl.*` config keys and defaults; the values themselves
/// travel in the `Map<String, ?>` handed to `SaslChannelBuilder.configure`.
/// The Rust struct keeps Java's name and constants, and additionally holds the
/// client-relevant subset of those values, parsed once from the client config
/// properties. The fields are crate-private: callers set them through the
/// `sasl.*` properties of a client config, as a Java caller does.
///
/// Currently supports PLAIN mechanism only.
///
/// Its `Debug` prints the mechanism, `[hidden]` for the JAAS string, and the
/// number of `sasl.*` values, never a value.
#[non_exhaustive]
#[doc(alias = "org.apache.kafka.common.config.SaslConfigs")]
pub struct SaslConfigs {
    /// SASL mechanism. Default: `"GSSAPI"` (matches Java `DEFAULT_SASL_MECHANISM`).
    /// Corresponds to `sasl.mechanism`.
    pub(crate) mechanism: String,

    /// The JAAS login configuration, `sasl.jaas.config`, which
    /// `JaasContext::load_client_context` parses.
    ///
    /// Example:
    /// ```text
    /// common.security.plain.PlainLoginModule required
    ///     username="alice" password="secret";
    /// ```
    ///
    /// A [`Password`] because Java defines `sasl.jaas.config` as
    /// `ConfigDef.Type.PASSWORD` (`org.apache.kafka.common.config.SaslConfigs#addClientSaslSupport`): the string embeds
    /// the credentials, so every rendering of it is `[hidden]`.
    pub(crate) jaas_config: Option<Password>,

    /// Every `sasl.*` value of the client's configuration: the parsed values,
    /// `None` for `null`, and the original value of each key no definition
    /// parsed. They are the entries of Java's channel-builder configs
    /// (`org.apache.kafka.common.network.ChannelBuilders#channelBuilderConfigs`)
    /// that `LoginManager` keys a login on and the logins read. Ordered, so the
    /// key a login is cached under hashes the same however it was built.
    pub(crate) configs: BTreeMap<String, Option<ParsedValue>>,
}

impl Default for SaslConfigs {
    fn default() -> Self {
        SaslConfigs {
            mechanism: SaslConfigs::DEFAULT_SASL_MECHANISM.to_owned(),
            jaas_config: None,
            configs: BTreeMap::new(),
        }
    }
}

impl fmt::Debug for SaslConfigs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SaslConfigs")
            .field("mechanism", &self.mechanism)
            .field("jaas_config", &self.jaas_config)
            .field("configs", &self.configs.len())
            .finish()
    }
}

impl SaslConfigs {
    /// The `sasl.*` settings of a configuration parsed with
    /// [`Self::add_client_sasl_support`]'s definitions: `sasl.mechanism` and
    /// `sasl.jaas.config`, which the channel builder reads, and every `sasl.*`
    /// value, which the logins are keyed on. An empty `sasl.jaas.config` is
    /// set, as in Java, where `JaasContext` then fails to parse it.
    ///
    /// # Errors
    ///
    /// [`Error::LocalIllegalState`] if a key's definition is missing or of
    /// another type, a defect of the definition rather than of the input.
    pub(crate) fn from_values(values: &mut ValuesReader<'_>) -> Result<SaslConfigs, Error> {
        Ok(SaslConfigs {
            mechanism: values.string(SaslConfigs::SASL_MECHANISM)?.to_string(),
            jaas_config: values.password_or_null(SaslConfigs::SASL_JAAS_CONFIG)?.cloned(),
            configs: values.configs_with_prefix("sasl."),
        })
    }
}

impl SaslConfigs {
    /// Defines the client `sasl.*` keys on `config`: Java's
    /// `SaslConfigs.addClientSaslSupport(ConfigDef)`, in Java's order, except
    /// the class-valued keys (CLAUDE.md §2): `sasl.client.callback.handler.class`,
    /// `sasl.login.callback.handler.class`, `sasl.login.class`,
    /// `sasl.oauthbearer.jwt.retriever.class` and
    /// `sasl.oauthbearer.jwt.validator.class`.
    ///
    /// Java names each key by a public `SaslConfigs` constant; only the ones
    /// this crate already exports are referenced by name, the others are
    /// written as literals to add no public constant.
    pub(crate) fn add_client_sasl_support(config: ConfigDef) -> ConfigDef {
        config
            .define(
                "sasl.kerberos.service.name",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define("sasl.kerberos.kinit.cmd", Type::String, "/usr/bin/kinit", Importance::Low)
            .define("sasl.kerberos.ticket.renew.window.factor", Type::Double, 0.80, Importance::Low)
            .define("sasl.kerberos.ticket.renew.jitter", Type::Double, 0.05, Importance::Low)
            .define("sasl.kerberos.min.time.before.relogin", Type::Long, 60_000i64, Importance::Low)
            .define_with_validator(
                "sasl.login.refresh.window.factor",
                Type::Double,
                0.80,
                Range::between(0.5, 1.0),
                Importance::Low,
            )
            .define_with_validator(
                "sasl.login.refresh.window.jitter",
                Type::Double,
                0.05,
                Range::between(0.0, 0.25),
                Importance::Low,
            )
            .define_with_validator(
                "sasl.login.refresh.min.period.seconds",
                Type::Short,
                60i16,
                Range::between(0, 900),
                Importance::Low,
            )
            .define_with_validator(
                "sasl.login.refresh.buffer.seconds",
                Type::Short,
                300i16,
                Range::between(0, 3600),
                Importance::Low,
            )
            .define(
                SaslConfigs::SASL_MECHANISM,
                Type::String,
                SaslConfigs::DEFAULT_SASL_MECHANISM,
                Importance::Medium,
            )
            .define(
                SaslConfigs::SASL_JAAS_CONFIG,
                Type::Password,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define("sasl.login.connect.timeout.ms", Type::Int, DefaultValue::Null, Importance::Low)
            .define("sasl.login.read.timeout.ms", Type::Int, DefaultValue::Null, Importance::Low)
            .define("sasl.login.retry.backoff.max.ms", Type::Long, 10_000i64, Importance::Low)
            .define("sasl.login.retry.backoff.ms", Type::Long, 100i64, Importance::Low)
            .define("sasl.oauthbearer.scope", Type::String, DefaultValue::Null, Importance::Medium)
            .define(
                "sasl.oauthbearer.client.credentials.client.id",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.client.credentials.client.secret",
                Type::Password,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define_with_validator(
                "sasl.oauthbearer.assertion.algorithm",
                Type::String,
                "RS256",
                CaseInsensitiveValidString::r#in(&["ES256", "RS256"]),
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.assertion.claim.aud",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define_with_validator(
                "sasl.oauthbearer.assertion.claim.exp.seconds",
                Type::Int,
                300,
                Range::between(0, 86400),
                Importance::Low,
            )
            .define(
                "sasl.oauthbearer.assertion.claim.iss",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.assertion.claim.jti.include",
                Type::Boolean,
                false,
                Importance::Medium,
            )
            .define_with_validator(
                "sasl.oauthbearer.assertion.claim.nbf.seconds",
                Type::Int,
                60,
                Range::between(0, 3600),
                Importance::Low,
            )
            .define(
                "sasl.oauthbearer.assertion.claim.sub",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.assertion.file",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.assertion.private.key.file",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.assertion.private.key.passphrase",
                Type::Password,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.assertion.template.file",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define("sasl.oauthbearer.scope.claim.name", Type::String, "scope", Importance::Low)
            .define("sasl.oauthbearer.sub.claim.name", Type::String, "sub", Importance::Low)
            .define(
                "sasl.oauthbearer.token.endpoint.url",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.jwks.endpoint.url",
                Type::String,
                DefaultValue::Null,
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.jwks.endpoint.refresh.ms",
                Type::Long,
                3_600_000i64,
                Importance::Low,
            )
            .define(
                "sasl.oauthbearer.jwks.endpoint.retry.backoff.max.ms",
                Type::Long,
                10_000i64,
                Importance::Low,
            )
            .define(
                "sasl.oauthbearer.jwks.endpoint.retry.backoff.ms",
                Type::Long,
                100i64,
                Importance::Low,
            )
            .define("sasl.oauthbearer.clock.skew.seconds", Type::Int, 30, Importance::Low)
            .define(
                "sasl.oauthbearer.allow.unverified.audience",
                Type::Boolean,
                false,
                Importance::Medium,
            )
            .define_with_validator(
                "sasl.oauthbearer.expected.audience",
                Type::List,
                Vec::<String>::new(),
                ValidList::any_non_duplicate_values(true, false),
                Importance::High,
            )
            .define(
                "sasl.oauthbearer.allow.unverified.issuer",
                Type::Boolean,
                false,
                Importance::Medium,
            )
            .define(
                "sasl.oauthbearer.expected.issuer",
                Type::String,
                DefaultValue::Null,
                Importance::High,
            )
            .define("sasl.oauthbearer.header.urlencode", Type::Boolean, false, Importance::Low)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default() {
        let config = SaslConfigs::default();
        assert_eq!(config.mechanism, "GSSAPI");
        assert!(config.jaas_config.is_none());
    }

    #[test]
    fn test_config_key_constants() {
        assert_eq!(SaslConfigs::SASL_MECHANISM, "sasl.mechanism");
        assert_eq!(SaslConfigs::SASL_JAAS_CONFIG, "sasl.jaas.config");
        assert_eq!(SaslConfigs::DEFAULT_SASL_MECHANISM, "GSSAPI");
        assert_eq!(SaslConfigs::GSSAPI_MECHANISM, "GSSAPI");
    }

    /// `{:?}` of a config holding credentials renders neither the password
    /// nor the JAAS string, while the non-secret fields stay visible.
    #[test]
    fn test_debug_redacts_jaas_config() {
        let jaas = Password::new(
            "common.security.plain.PlainLoginModule required \
             username=\"jaas-user\" password=\"jaas-S3cr3t-Pa55\";",
        );
        let config = SaslConfigs {
            mechanism: "PLAIN".to_owned(),
            jaas_config: Some(jaas.clone()),
            configs: BTreeMap::from([
                (SaslConfigs::SASL_JAAS_CONFIG.to_owned(), Some(ParsedValue::Password(jaas))),
                (
                    "sasl.madeup.secret".to_owned(),
                    Some(ParsedValue::String("jaas-S3cr3t-Pa55".to_owned())),
                ),
            ]),
        };

        let rendered = format!("{config:?}");
        assert_eq!(
            rendered,
            "SaslConfigs { mechanism: \"PLAIN\", jaas_config: Some([hidden]), configs: 2 }"
        );
        let pretty = format!("{config:#?}");
        assert!(pretty.contains("mechanism: \"PLAIN\""));
        for secret in ["jaas-S3cr3t-Pa55", "PlainLoginModule", "jaas-user"] {
            assert!(!pretty.contains(secret), "the JAAS string leaked");
        }
    }
}
