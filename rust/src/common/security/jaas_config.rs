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

//! The parser of `sasl.jaas.config`, `org.apache.kafka.common.security.JaasConfig`.

use std::collections::HashMap;

use crate::common::Error;
use crate::common::config::types::Password;
use crate::common::security::jdk::AppConfigurationEntry;
use crate::common::security::jdk::StreamTokenizer;
use crate::common::security::jdk::app_configuration_entry::LoginModuleControlFlag;

/// JAAS configuration parser that constructs a JAAS configuration object with a
/// single login context from the Kafka configuration option
/// `SaslConfigs::SASL_JAAS_CONFIG`.
///
/// JAAS configuration file format is described in the JDK's documentation of
/// the login configuration file. The format of the property value is:
///
/// ```text
/// <loginModuleClass> <controlFlag> (<optionName>=<optionValue>)*;
/// ```
///
/// Java's class extends `javax.security.auth.login.Configuration`. It is the
/// only configuration this client has, since a static JAAS file is not read, so
/// the Rust struct stands alone.
#[doc(alias = "org.apache.kafka.common.security.JaasConfig")]
#[derive(Clone, Debug)]
pub(crate) struct JaasConfig {
    login_context_name: String,
    config_entries: Vec<AppConfigurationEntry>,
}

impl JaasConfig {
    /// Parses `jaas_config_params`, the value of `sasl.jaas.config`, as the
    /// entries of the login context `login_context_name`.
    ///
    /// # Arguments
    ///
    /// - `login_context_name` - the name of the only login context
    /// - `jaas_config_params` - the login modules, in the format above
    ///
    /// # Errors
    ///
    /// `Error::is_local_illegal_argument_error` if the value is not a list of
    /// at least one well-formed login module entry.
    ///
    /// # Translation notes
    ///
    /// Java quotes the offending token in "Value not specified for key '…'" and
    /// "Invalid login module control flag '…'". In a malformed value that token
    /// can be part of a password, so these messages print `[hidden]` in its
    /// place. Java's `KafkaException` for an `IOException` cannot happen: the
    /// input is a string in memory.
    #[doc(alias = "org.apache.kafka.common.security.JaasConfig#JaasConfig")]
    pub(crate) fn new(login_context_name: &str, jaas_config_params: &str) -> Result<Self, Error> {
        // Java calls `slashSlashComments(true)`, `slashStarComments(true)` and
        // `wordChars` for `-`, `_` and `$`; the stand-in has those settings.
        let mut tokenizer = StreamTokenizer::new(jaas_config_params);

        let mut config_entries = Vec::new();
        while tokenizer.next_token() != StreamTokenizer::TT_EOF {
            config_entries.push(Self::parse_app_configuration_entry(&mut tokenizer)?);
        }
        if config_entries.is_empty() {
            return Err(Error::local_illegal_argument("Login module not specified in JAAS config"));
        }

        Ok(JaasConfig { login_context_name: login_context_name.to_owned(), config_entries })
    }

    /// Returns the entries of the login context `name`, or `None` for any
    /// other name.
    ///
    /// # Arguments
    ///
    /// - `name` - the login context's name
    #[doc(alias = "org.apache.kafka.common.security.JaasConfig#getAppConfigurationEntry")]
    pub(crate) fn get_app_configuration_entry(&self, name: &str) -> Option<&[AppConfigurationEntry]> {
        (self.login_context_name == name).then_some(self.config_entries.as_slice())
    }

    fn login_module_control_flag(flag: Option<&str>) -> Result<LoginModuleControlFlag, Error> {
        let Some(flag) = flag else {
            return Err(Error::local_illegal_argument(
                "Login module control flag is not available in the JAAS config",
            ));
        };

        // Java's `toUpperCase(Locale.ROOT)`, the full Unicode mapping.
        match flag.to_uppercase().as_str() {
            "REQUIRED" => Ok(LoginModuleControlFlag::Required),
            "REQUISITE" => Ok(LoginModuleControlFlag::Requisite),
            "SUFFICIENT" => Ok(LoginModuleControlFlag::Sufficient),
            "OPTIONAL" => Ok(LoginModuleControlFlag::Optional),
            // Java quotes the flag, which a malformed value can take from a
            // password.
            _ => Err(Error::local_illegal_argument(format!(
                "Invalid login module control flag '{}' in JAAS config",
                Password::HIDDEN
            ))),
        }
    }

    fn parse_app_configuration_entry(tokenizer: &mut StreamTokenizer<'_>) -> Result<AppConfigurationEntry, Error> {
        let login_module = tokenizer.sval().map(str::to_owned);
        if tokenizer.next_token() == StreamTokenizer::TT_EOF {
            return Err(Error::local_illegal_argument(
                "Login module control flag not specified in JAAS config",
            ));
        }
        let control_flag = Self::login_module_control_flag(tokenizer.sval())?;
        let mut options = HashMap::new();
        while tokenizer.next_token() != StreamTokenizer::TT_EOF && tokenizer.ttype() != ';' as i32 {
            let key = tokenizer.sval().map(str::to_owned);
            if tokenizer.next_token() != '=' as i32
                || tokenizer.next_token() == StreamTokenizer::TT_EOF
                || tokenizer.sval().is_none()
            {
                // Java quotes the key, which a malformed value can take from a
                // password: a quoted password `ab<LF>cd` ends at the line break,
                // and `cd` is read as the next key.
                return Err(Error::local_illegal_argument(format!(
                    "Value not specified for key '{}' in JAAS config",
                    Password::HIDDEN
                )));
            }
            let value = tokenizer.sval().map(str::to_owned).unwrap_or_default();
            // Java's `HashMap` keys a `null` key (a key token that is not a
            // word or a string, followed by `=` and a value) as `null`; no
            // login module reads it, and it has no `String` form here.
            if let Some(key) = key {
                options.insert(key, value);
            }
        }
        if tokenizer.ttype() != ';' as i32 {
            return Err(Error::local_illegal_argument("JAAS config entry not terminated by semi-colon"));
        }
        // Java's `AppConfigurationEntry` refuses a `null` or empty module name.
        AppConfigurationEntry::new(login_module.unwrap_or_default(), control_flag, options)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HIDDEN_KEY: &str = "Value not specified for key '[hidden]' in JAAS config";
    const HIDDEN_FLAG: &str = "Invalid login module control flag '[hidden]' in JAAS config";
    const NO_FLAG: &str = "Login module control flag not specified in JAAS config";
    const NO_SEMICOLON: &str = "JAAS config entry not terminated by semi-colon";
    const NO_MODULE: &str = "Login module not specified in JAAS config";

    fn entries(jaas: &str) -> Result<Vec<AppConfigurationEntry>, Error> {
        let config = JaasConfig::new("KafkaClient", jaas)?;
        Ok(config.get_app_configuration_entry("KafkaClient").unwrap().to_vec())
    }

    fn single(jaas: &str) -> (String, LoginModuleControlFlag, HashMap<String, String>) {
        // The assertion messages name no JAAS string: test credentials are not
        // printed either.
        let entries = entries(jaas).unwrap_or_else(|e| panic!("valid, got: {}", e.message()));
        assert_eq!(entries.len(), 1);
        let entry = &entries[0];
        (
            entry.get_login_module_name().to_owned(),
            entry.get_control_flag(),
            entry.get_options().clone(),
        )
    }

    fn options(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    /// Each row is what Kafka 4.4.0's `JaasConfig` on OpenJDK 17 returns for
    /// the input, except that the two messages quoting a token print
    /// `[hidden]` where Java prints the token.
    #[test]
    fn test_parses_like_java() {
        use LoginModuleControlFlag::*;
        type Valid<'a> = (&'a str, &'a str, LoginModuleControlFlag, &'a [(&'a str, &'a str)]);
        let valid: &[Valid<'_>] = &[
            (
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\";",
                "org.apache.kafka.common.security.plain.PlainLoginModule",
                Required,
                &[("username", "u"), ("password", "p")],
            ),
            ("x required password=\"ab\\\ncd\";", "x", Required, &[("password", "ab\ncd")]),
            ("x required k=v k=w;", "x", Required, &[("k", "w")]),
            ("x REQUIRED;", "x", Required, &[]),
            ("x Required;", "x", Required, &[]),
            // Java's `toUpperCase(Locale.ROOT)` maps the dotless i to `I`.
            ("x requ\u{131}red;", "x", Required, &[]),
            ("x required k =\"v\";", "x", Required, &[("k", "v")]),
            (
                "x required \"prop name\"=propValue;",
                "x",
                Required,
                &[("prop name", "propValue")],
            ),
            ("\"quoted module\" optional;", "quoted module", Optional, &[]),
            ("x /* c */ sufficient // c\n k='v';", "x", Sufficient, &[("k", "v")]),
            // A key that is neither a word nor a string: Java stores it under a
            // `null` key, which no login module reads; it is left out here.
            ("x required 3=v;", "x", Required, &[]),
        ];
        for (i, (jaas, module, flag, expected)) in valid.iter().enumerate() {
            assert!(single(jaas) == (module.to_string(), *flag, options(expected)), "valid case {i}");
        }

        let invalid: &[(&str, &str)] = &[
            ("x required password=\"ab\ncd\";", HIDDEN_KEY),
            ("x required password=\"ab\rcd\";", HIDDEN_KEY),
            ("x required password=\"ab\ncd\" ;", HIDDEN_KEY),
            ("x required password=\"ab\ncd;", HIDDEN_KEY),
            ("x required password=ab\\cd;", HIDDEN_KEY),
            ("x required =v;", HIDDEN_KEY),
            ("x required k=;", HIDDEN_KEY),
            ("x required k=/etc/x.keytab;", HIDDEN_KEY),
            ("x required k=-x;", HIDDEN_KEY),
            ("x required k=.5;", HIDDEN_KEY),
            ("x required k", HIDDEN_KEY),
            ("x required k=", HIDDEN_KEY),
            ("x required pass word=v;", HIDDEN_KEY),
            ("x secret-flag k=v;", HIDDEN_FLAG),
            // Java's `AppConfigurationEntry` throws without a message.
            ("; required;", ""),
            ("\"\" required;", ""),
            ("3 required;", ""),
            ("x required;;", NO_FLAG),
            ("x required k=\"v\";;", NO_FLAG),
            ("x", NO_FLAG),
            ("x required", NO_SEMICOLON),
            ("x required k=v", NO_SEMICOLON),
            ("x required k=\"v", NO_SEMICOLON),
            ("", NO_MODULE),
            (" ", NO_MODULE),
            ("// only a comment", NO_MODULE),
        ];
        for (i, (jaas, message)) in invalid.iter().enumerate() {
            let error = entries(jaas).err().unwrap_or_else(|| panic!("invalid case {i} accepted"));
            assert!(error.is_local_illegal_argument_error(), "invalid case {i}");
            assert_eq!(error.message(), *message, "invalid case {i}");
        }
    }

    /// `JaasConfig` parses any number of entries; only `JaasContext` limits a
    /// client to one.
    #[test]
    fn test_multiple_entries_in_order() {
        let entries = entries("x required k=v; y optional; z sufficient a=\"b\"; w requisite;").unwrap();
        let summary: Vec<_> = entries
            .iter()
            .map(|e| (e.get_login_module_name(), e.get_control_flag(), e.get_options().len()))
            .collect();
        assert_eq!(
            summary,
            [
                ("x", LoginModuleControlFlag::Required, 1),
                ("y", LoginModuleControlFlag::Optional, 0),
                ("z", LoginModuleControlFlag::Sufficient, 1),
                ("w", LoginModuleControlFlag::Requisite, 0),
            ]
        );
    }

    #[test]
    fn test_other_context_name_has_no_entries() {
        let config = JaasConfig::new("KafkaClient", "x required;").unwrap();
        assert!(config.get_app_configuration_entry("KafkaServer").is_none());
        assert_eq!(config.get_app_configuration_entry("KafkaClient").unwrap().len(), 1);
    }

    /// No message, `Debug` or `Display` of a JAAS error prints a token of the
    /// configuration, which in a malformed value can be part of a password.
    #[test]
    fn test_errors_print_no_secret() {
        let cases = [
            // A raw line break ends the quoted password: Java reports the rest
            // of it as a key.
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" \
             password=\"made-up\nS3cr3t\";",
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" \
             password=\"made-up\rS3cr3t\";",
            // An unquoted password Java does not take.
            "org.apache.kafka.common.security.plain.PlainLoginModule required password=made-up/S3cr3t;",
            "org.apache.kafka.common.security.plain.PlainLoginModule required password made-up-S3cr3t;",
            // A password where the control flag belongs.
            "org.apache.kafka.common.security.plain.PlainLoginModule made-up-S3cr3t password=\"x\";",
        ];
        for jaas in cases {
            let error = entries(jaas).expect_err("malformed");
            for rendered in [error.message().to_owned(), error.to_string(), format!("{error:?}")] {
                assert!(!rendered.contains("S3cr3t"), "a JAAS error printed a secret");
                assert!(!rendered.contains("made-up"), "a JAAS error printed a secret");
            }
        }
    }

    #[test]
    fn test_debug_prints_no_option_value() {
        let config = JaasConfig::new(
            "KafkaClient",
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"made-up-user\" \
             password=\"made-up-S3cr3t\";",
        )
        .unwrap();
        for rendered in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(!rendered.contains("made-up"), "an option value leaked");
            assert!(!rendered.contains("password"), "an option name leaked");
            assert!(rendered.contains("options: 2"));
        }
    }
}
