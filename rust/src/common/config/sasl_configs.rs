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
//! The credentials have two forms. `sasl.jaas.config` is Java's, kept so that a
//! configuration written for Java's clients works here unchanged.
//! `sasl.username` and `sasl.password` are librdkafka's, and have no Java
//! counterpart: [`SaslConfigs::from_values`] turns them into the
//! `sasl.jaas.config` entry Java's login framework reads, so nothing below the
//! configuration knows which form was written.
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
use crate::common::security::plain::PlainLoginModule;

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
    /// The login module is named by Java's class name, exactly:
    /// `org.apache.kafka.common.security.plain.PlainLoginModule`. This crate
    /// has no such package; the name is kept so that a value written for
    /// Java's clients works here unchanged.
    pub const SASL_JAAS_CONFIG: &str = "sasl.jaas.config";

    /// Config key: `sasl.username`, librdkafka's key, with no Java
    /// counterpart: the user name of a mechanism that logs in with a user
    /// name and a password (PLAIN). Set with [`Self::SASL_PASSWORD`], in place
    /// of [`Self::SASL_JAAS_CONFIG`].
    ///
    /// Defined as a `PASSWORD`, like [`Self::SASL_PASSWORD`], so the client's
    /// values log prints `[hidden]` for it: librdkafka marks both keys
    /// sensitive, and Java's form keeps the user name inside
    /// `sasl.jaas.config`, itself a `PASSWORD`.
    pub(crate) const SASL_USERNAME: &str = "sasl.username";

    /// Config key: `sasl.password`, librdkafka's key, with no Java
    /// counterpart: the password that goes with [`Self::SASL_USERNAME`].
    pub(crate) const SASL_PASSWORD: &str = "sasl.password";

    /// Config key: `sasl.mechanisms`, librdkafka's name for
    /// [`Self::SASL_MECHANISM`], with no Java counterpart. It is not a key of
    /// the definition: `CommonClientConfigs::pre_process_sasl_mechanisms`
    /// reads it as `sasl.mechanism` before the configuration is parsed.
    pub(crate) const SASL_MECHANISMS: &str = "sasl.mechanisms";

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

    /// The JAAS login configuration, which
    /// `JaasContext::load_client_context` parses: the value of
    /// `sasl.jaas.config`, or the entry built from `sasl.username` and
    /// `sasl.password` when those are set in its place.
    ///
    /// Example:
    /// ```text
    /// org.apache.kafka.common.security.plain.PlainLoginModule required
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
    /// Without `sasl.jaas.config`, a `sasl.username` and a `sasl.password`
    /// become the JAAS entry of the mechanism's login module
    /// ([`Self::jaas_config_entry`]), so the login framework reads them as it
    /// reads a value the user wrote. The client configurations refuse the two
    /// forms together and one of the two keys alone
    /// (`CommonClientConfigs::post_validate_sasl_username_password`).
    ///
    /// # Errors
    ///
    /// [`Error::LocalIllegalState`] if a key's definition is missing or of
    /// another type, a defect of the definition rather than of the input.
    pub(crate) fn from_values(values: &mut ValuesReader<'_>) -> Result<SaslConfigs, Error> {
        let mechanism = values.string(SaslConfigs::SASL_MECHANISM)?.to_string();
        let mut jaas_config = values.password_or_null(SaslConfigs::SASL_JAAS_CONFIG)?.cloned();
        let username = values.password_or_null(SaslConfigs::SASL_USERNAME)?;
        let password = values.password_or_null(SaslConfigs::SASL_PASSWORD)?;
        if jaas_config.is_none()
            && let (Some(username), Some(password)) = (username, password)
            && let Some(login_module) = SaslConfigs::username_password_login_module(&mechanism)
        {
            jaas_config = Some(SaslConfigs::jaas_config_entry(login_module, username.value(), password.value()));
        }
        Ok(SaslConfigs { mechanism, jaas_config, configs: values.configs_with_prefix("sasl.") })
    }

    /// The login module that logs in with a user name and a password under
    /// `mechanism`, by the name `sasl.jaas.config` gives it, or `None` for a
    /// mechanism that logs in another way. `sasl.username` and
    /// `sasl.password` are read only for these mechanisms, as in librdkafka.
    pub(crate) fn username_password_login_module(mechanism: &str) -> Option<&'static str> {
        (mechanism == SaslConfigs::PLAIN_MECHANISM).then_some(PlainLoginModule::NAME)
    }

    /// The `sasl.jaas.config` value that gives `login_module` a `username` and
    /// a `password`:
    ///
    /// ```text
    /// <login_module> required username="<username>" password="<password>";
    /// ```
    ///
    /// Both values are written as quoted strings that `JaasConfig` reads back
    /// unchanged, whatever they hold: a backslash and a double quote are
    /// escaped, and a line feed and a carriage return, which would end the
    /// string, are written as `\n` and `\r`.
    fn jaas_config_entry(login_module: &str, username: &str, password: &str) -> Password {
        let mut entry = String::with_capacity(login_module.len() + username.len() + password.len() + 40);
        entry.push_str(login_module);
        entry.push_str(" required username=\"");
        push_jaas_quoted(&mut entry, username);
        entry.push_str("\" password=\"");
        push_jaas_quoted(&mut entry, password);
        entry.push_str("\";");
        Password::new(entry)
    }
}

/// Appends `value` to `entry` as the content of a double-quoted JAAS string
/// (`java.io.StreamTokenizer`'s quoted string, as `JaasConfig` sets it up).
fn push_jaas_quoted(entry: &mut String, value: &str) {
    for c in value.chars() {
        match c {
            '\\' => entry.push_str("\\\\"),
            '"' => entry.push_str("\\\""),
            '\n' => entry.push_str("\\n"),
            '\r' => entry.push_str("\\r"),
            other => entry.push(other),
        }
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
    ///
    /// After Java's keys come the two Java does not have, librdkafka's
    /// `sasl.username` and `sasl.password`, both `PASSWORD`s.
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
            .define(SaslConfigs::SASL_USERNAME, Type::Password, DefaultValue::Null, Importance::High)
            .define(SaslConfigs::SASL_PASSWORD, Type::Password, DefaultValue::Null, Importance::High)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::LazyLock;

    use super::*;
    use crate::common::config::abstract_config::{AbstractConfig, string_originals};
    use crate::common::security::jaas_context::jaas_option;

    static SASL_DEF: LazyLock<ConfigDef> = LazyLock::new(|| SaslConfigs::add_client_sasl_support(ConfigDef::new()));

    /// The `sasl.*` settings a client reads from `props`, and the keys read.
    fn sasl_configs(props: &[(&str, &str)]) -> (SaslConfigs, Vec<&'static str>) {
        let props: HashMap<String, String> = props.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect();
        let config = AbstractConfig::new(&SASL_DEF, string_originals(&props), false).unwrap();
        let mut values = ValuesReader::new(&config);
        let configs = SaslConfigs::from_values(&mut values).unwrap();
        (configs, values.into_read_keys())
    }

    /// `sasl.username` and `sasl.password` become the PLAIN login module's
    /// entry, named as Java names the module, and the login framework reads
    /// the two options from it.
    #[test]
    fn test_username_and_password_become_the_plain_login_entry() {
        let (user, pass) = ("alice", "wonderland");
        let (configs, read) = sasl_configs(&[
            (SaslConfigs::SASL_MECHANISM, "PLAIN"),
            (SaslConfigs::SASL_USERNAME, user),
            (SaslConfigs::SASL_PASSWORD, pass),
        ]);
        let entry = configs.jaas_config.as_ref().expect("the entry is built");
        assert_eq!(
            entry.value(),
            format!(
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"{user}\" \
                 password=\"{pass}\";"
            )
        );
        assert_eq!(jaas_option(&configs, "username").as_deref(), Some(user));
        assert_eq!(jaas_option(&configs, "password").as_deref(), Some(pass));
        // Both keys are read, so a client marks them used, and both are among
        // the values a login is keyed on.
        for key in [SaslConfigs::SASL_USERNAME, SaslConfigs::SASL_PASSWORD] {
            assert!(read.contains(&key), "{key}: {read:?}");
            assert!(matches!(configs.configs.get(key), Some(Some(_))), "{key}");
        }
        // Both are `Password`s: no rendering of the settings shows either, and
        // each prints as the values log prints it.
        let rendered = format!("{configs:?} {:?}", configs.configs);
        for (key, value) in [(SaslConfigs::SASL_USERNAME, user), (SaslConfigs::SASL_PASSWORD, pass)] {
            assert!(!rendered.contains(value), "{key}: {rendered}");
            let parsed = configs.configs.get(key).and_then(Option::as_ref).expect(key);
            assert_eq!(parsed.to_string(), Password::HIDDEN, "{key}");
        }
    }

    /// The two keys build an entry only when there is none to read and the
    /// mechanism logs in with a user name and a password.
    #[test]
    fn test_username_and_password_without_an_entry_to_build() {
        // `sasl.jaas.config` is kept as written.
        let jaas = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"bob\";";
        let (configs, _) = sasl_configs(&[
            (SaslConfigs::SASL_MECHANISM, "PLAIN"),
            (SaslConfigs::SASL_JAAS_CONFIG, jaas),
            (SaslConfigs::SASL_USERNAME, "alice"),
            (SaslConfigs::SASL_PASSWORD, "wonderland"),
        ]);
        assert_eq!(configs.jaas_config.as_ref().map(Password::value), Some(jaas));

        // One key alone builds nothing.
        for key in [SaslConfigs::SASL_USERNAME, SaslConfigs::SASL_PASSWORD] {
            let (configs, _) = sasl_configs(&[(SaslConfigs::SASL_MECHANISM, "PLAIN"), (key, "x")]);
            assert!(configs.jaas_config.is_none(), "{key}");
        }

        // Another mechanism, Java's default included, does not read the keys.
        for mechanism in [None, Some("GSSAPI"), Some("OAUTHBEARER"), Some("plain")] {
            let mut props = vec![
                (SaslConfigs::SASL_USERNAME, "alice"),
                (SaslConfigs::SASL_PASSWORD, "wonderland"),
            ];
            props.extend(mechanism.map(|m| (SaslConfigs::SASL_MECHANISM, m)));
            let (configs, _) = sasl_configs(&props);
            assert!(configs.jaas_config.is_none(), "{mechanism:?}");
        }

        // Neither key: nothing changes.
        let (configs, _) = sasl_configs(&[(SaslConfigs::SASL_MECHANISM, "PLAIN")]);
        assert!(configs.jaas_config.is_none());
        assert_eq!(
            SaslConfigs::username_password_login_module("PLAIN"),
            Some(PlainLoginModule::NAME)
        );
        assert_eq!(SaslConfigs::username_password_login_module("SCRAM-SHA-256"), None);
    }

    /// Whatever a user name or a password holds, `JaasConfig` reads it back
    /// from the built entry unchanged: the characters that end or escape a
    /// quoted string, the ones that start a comment or end an entry outside
    /// one, and text that looks like another option.
    #[test]
    fn test_jaas_config_entry_reads_back_unchanged() {
        let values = [
            "",
            " ",
            " leading and trailing ",
            "plain",
            "with \"double\" quotes",
            "with 'single' quotes",
            "ends with a backslash\\",
            "\\",
            "\\\\",
            "\\\"",
            "back\\slash",
            "octal look-alike \\101 \\7 \\377",
            "escape look-alikes \\n \\r \\t \\a \\b \\f \\v",
            "line\nfeed",
            "carriage\rreturn",
            "both\r\nends",
            "\n",
            "tab\tand bell\u{7} and nul\u{0}",
            "semi;colon",
            "\"; password=\"injected",
            "x\" password=\"y\" extra=\"z",
            "// not a comment",
            "/* not a comment */",
            "# not a comment",
            "key=value",
            "caf\u{e9} \u{4e2d}\u{6587} \u{1f512} \u{ffff}",
        ];
        for username in values {
            for password in values {
                let entry = SaslConfigs::jaas_config_entry(PlainLoginModule::NAME, username, password);
                let configs = SaslConfigs { jaas_config: Some(entry), ..SaslConfigs::default() };
                let context =
                    crate::common::security::JaasContext::load_client_context(&configs).unwrap_or_else(|error| {
                        panic!("the entry of {username:?} and {password:?} does not parse: {error}")
                    });
                let entries = context.configuration_entries();
                assert_eq!(entries.len(), 1, "{username:?} {password:?}");
                assert_eq!(entries[0].get_login_module_name(), PlainLoginModule::NAME);
                let options = entries[0].get_options();
                assert_eq!(options.len(), 2, "{username:?} {password:?}: {:?}", options.keys());
                assert_eq!(options.get("username").map(String::as_str), Some(username));
                assert_eq!(options.get("password").map(String::as_str), Some(password));
            }
        }
    }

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
        assert_eq!(SaslConfigs::SASL_USERNAME, "sasl.username");
        assert_eq!(SaslConfigs::SASL_PASSWORD, "sasl.password");
        assert_eq!(SaslConfigs::DEFAULT_SASL_MECHANISM, "GSSAPI");
        assert_eq!(SaslConfigs::GSSAPI_MECHANISM, "GSSAPI");
    }

    /// `{:?}` of a config holding credentials renders neither the password
    /// nor the JAAS string, while the non-secret fields stay visible.
    #[test]
    fn test_debug_redacts_jaas_config() {
        let jaas = Password::new(
            "org.apache.kafka.common.security.plain.PlainLoginModule required \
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
