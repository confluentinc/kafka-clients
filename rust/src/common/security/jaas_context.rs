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

//! The JAAS login context of a client, `org.apache.kafka.common.security.JaasContext`.

use std::collections::HashSet;
use std::fmt;

use log::debug;

use crate::common::Error;
use crate::common::config::ConfigDef;
use crate::common::config::SaslConfigs;
use crate::common::config::types::Password;
use crate::common::security::JaasConfig;
use crate::common::security::JaasUtils;
use crate::common::security::jdk::AppConfigurationEntry;

/// The login context of a SASL client: the login modules of `sasl.jaas.config`.
///
/// Java's class is not `@InterfaceAudience.Public`, so it is crate-private
/// (CLAUDE.md §2). Only the client side is translated: `loadServerContext` is
/// the broker's.
#[doc(alias = "org.apache.kafka.common.security.JaasContext")]
#[derive(Clone)]
pub(crate) struct JaasContext {
    name: String,
    r#type: Type,
    configuration: JaasConfig,
    configuration_entries: Vec<AppConfigurationEntry>,
    dynamic_jaas_config: Option<Password>,
}

/// The type of the SASL login context, it should be SERVER for the broker and
/// CLIENT for the clients (consumer, producer, etc.). This is used to validate
/// behaviour (e.g. some functionality is only available in the broker or
/// clients).
#[doc(alias = "org.apache.kafka.common.security.JaasContext$Type")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Type {
    /// A client's context.
    Client,
    /// A broker's context.
    #[cfg_attr(not(test), expect(dead_code))]
    Server,
}

impl JaasContext {
    const GLOBAL_CONTEXT_NAME_CLIENT: &str = "KafkaClient";

    /// Returns an instance of this class.
    ///
    /// If JAAS configuration property `SaslConfigs::SASL_JAAS_CONFIG` is
    /// specified, the configuration object is created by parsing the property
    /// value. Otherwise, the default Configuration is returned. The context name
    /// is always `KafkaClient`.
    ///
    /// # Arguments
    ///
    /// - `configs` - the client's `sasl.*` configuration
    ///
    /// # Errors
    ///
    /// `Error::is_local_illegal_argument_error` if `sasl.jaas.config` is
    /// malformed, does not name exactly one login module, names a refused
    /// module, or is not set.
    #[doc(alias = "org.apache.kafka.common.security.JaasContext#loadClientContext")]
    pub(crate) fn load_client_context(configs: &SaslConfigs) -> Result<JaasContext, Error> {
        let dynamic_jaas_config = configs.jaas_config.as_ref();
        Self::load(Type::Client, None, Self::GLOBAL_CONTEXT_NAME_CLIENT, dynamic_jaas_config)
    }

    #[doc(alias = "org.apache.kafka.common.security.JaasContext#load")]
    pub(crate) fn load(
        context_type: Type,
        listener_context_name: Option<&str>,
        global_context_name: &str,
        dynamic_jaas_config: Option<&Password>,
    ) -> Result<JaasContext, Error> {
        let Some(dynamic_jaas_config) = dynamic_jaas_config else {
            return Self::default_context(context_type, listener_context_name, global_context_name);
        };
        let jaas_config = JaasConfig::new(global_context_name, dynamic_jaas_config.value())?;
        let context_modules = jaas_config.get_app_configuration_entry(global_context_name);
        match context_modules {
            None | Some([]) => Err(Error::local_illegal_argument(
                "JAAS config property does not contain any login modules",
            )),
            Some([module]) => {
                Self::return_if_login_module_is_not_allowed(module)?;
                JaasContext::new(
                    global_context_name,
                    context_type,
                    jaas_config,
                    Some(dynamic_jaas_config.clone()),
                )
            },
            Some(modules) => Err(Error::local_illegal_argument(format!(
                "JAAS config property contains {} login modules, should be 1 module",
                modules.len()
            ))),
        }
    }

    /// Java's `throwIfLoginModuleIsNotAllowed`, as Java runs it when neither
    /// of its system properties is set.
    ///
    /// Java reads the allowed and the disallowed login modules from the JVM
    /// system properties `JaasUtils::ALLOWED_LOGIN_MODULES_CONFIG` and the
    /// deprecated `JaasUtils::DISALLOWED_LOGIN_MODULES_CONFIG`. A Rust program
    /// cannot set either, and nothing replaces them: the default list applies,
    /// so `JndiLoginModule` and `LdapLoginModule` are refused, with Java's
    /// message, `-D` flag included. A list to widen would have nothing to
    /// allow: only the login modules this crate implements can load.
    #[doc(alias = "org.apache.kafka.common.security.JaasContext#throwIfLoginModuleIsNotAllowed")]
    pub(crate) fn return_if_login_module_is_not_allowed(
        app_configuration_entry: &AppConfigurationEntry,
    ) -> Result<(), Error> {
        // Java's `String.trim()`, which strips every character up to U+0020
        // and nothing else.
        let login_module_name = ConfigDef::trim(app_configuration_entry.get_login_module_name());
        let disallowed_login_module_list: HashSet<&str> = JaasUtils::DISALLOWED_LOGIN_MODULES_DEFAULT
            .split(',')
            .map(ConfigDef::trim)
            .collect();
        if disallowed_login_module_list.contains(login_module_name) {
            return Err(Error::local_illegal_argument(format!(
                "{login_module_name} is not allowed. The system property '{}' is deprecated. Use the {} to allow this \
                 module. e.g.,-D{}={login_module_name}",
                JaasUtils::DISALLOWED_LOGIN_MODULES_CONFIG,
                JaasUtils::ALLOWED_LOGIN_MODULES_CONFIG,
                JaasUtils::ALLOWED_LOGIN_MODULES_CONFIG,
            )));
        }
        Ok(())
    }

    /// Java loads the JVM's static JAAS configuration here, the file the
    /// system property `JaasUtils::JAVA_LOGIN_CONFIG_PARAM` names. This client
    /// reads no static configuration, and nothing replaces the property, so
    /// the context is never found and the result is always Java's error for an
    /// unset property, which names it.
    fn default_context(
        context_type: Type,
        listener_context_name: Option<&str>,
        global_context_name: &str,
    ) -> Result<JaasContext, Error> {
        if context_type == Type::Client {
            debug!(
                "System property '{}' and Kafka SASL property '{}' are not set, using default JAAS configuration.",
                JaasUtils::JAVA_LOGIN_CONFIG_PARAM,
                SaslConfigs::SASL_JAAS_CONFIG
            );
        } else {
            debug!(
                "System property '{}' is not set, using default JAAS configuration.",
                JaasUtils::JAVA_LOGIN_CONFIG_PARAM
            );
        }

        let listener_name_text = listener_context_name.map(|name| format!(" or '{name}'")).unwrap_or_default();
        Err(Error::local_illegal_argument(format!(
            "Could not find a '{global_context_name}'{listener_name_text} entry in the JAAS configuration. System \
             property '{}' is not set",
            JaasUtils::JAVA_LOGIN_CONFIG_PARAM
        )))
    }

    #[doc(alias = "org.apache.kafka.common.security.JaasContext#JaasContext")]
    pub(crate) fn new(
        name: &str,
        r#type: Type,
        configuration: JaasConfig,
        dynamic_jaas_config: Option<Password>,
    ) -> Result<JaasContext, Error> {
        let Some(entries) = configuration.get_app_configuration_entry(name) else {
            return Err(Error::local_illegal_argument(format!(
                "Could not find a '{name}' entry in this JAAS configuration."
            )));
        };
        let configuration_entries = entries.to_vec();
        Ok(JaasContext {
            name: name.to_owned(),
            r#type,
            configuration,
            configuration_entries,
            dynamic_jaas_config,
        })
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) fn r#type(&self) -> Type {
        self.r#type
    }

    pub(crate) fn configuration(&self) -> &JaasConfig {
        &self.configuration
    }

    pub(crate) fn configuration_entries(&self) -> &[AppConfigurationEntry] {
        &self.configuration_entries
    }

    pub(crate) fn dynamic_jaas_config(&self) -> Option<&Password> {
        self.dynamic_jaas_config.as_ref()
    }

    /// Returns the configuration option for `key` from this context. If login
    /// module name is specified, return option value only from that module.
    ///
    /// # Arguments
    ///
    /// - `configuration_entries` - the entries to search
    /// - `key` - the option's name
    /// - `login_module_name` - the module to read it from, or `None` for any
    #[doc(alias = "org.apache.kafka.common.security.JaasContext#configEntryOption")]
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) fn config_entry_option<'a>(
        configuration_entries: &'a [AppConfigurationEntry],
        key: &str,
        login_module_name: Option<&str>,
    ) -> Option<&'a str> {
        configuration_entries
            .iter()
            .filter(|entry| login_module_name.is_none_or(|name| name == entry.get_login_module_name()))
            .find_map(|entry| entry.get_options().get(key).map(String::as_str))
    }
}

impl fmt::Debug for JaasContext {
    // The entries print their option names only, and the JAAS string is a
    // `Password`, so no credential is printed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JaasContext")
            .field("name", &self.name)
            .field("type", &self.r#type)
            .field("configuration_entries", &self.configuration_entries)
            .field("dynamic_jaas_config", &self.dynamic_jaas_config)
            .finish_non_exhaustive()
    }
}

/// Test helper: the option `key` of the login module of `config`'s JAAS
/// context, as Java's `PlainLoginModule` reads `username` and `password`.
#[cfg(test)]
pub(crate) fn jaas_option(config: &SaslConfigs, key: &str) -> Option<String> {
    let context = JaasContext::load_client_context(config).ok()?;
    context.configuration_entries().first()?.get_options().get(key).cloned()
}

/// Translated from `org.apache.kafka.common.security.JaasContextTest`: tests
/// parsing of `sasl.jaas.config` and verifies that the format and parsing are
/// consistent with JAAS configuration files loaded by the JRE.
///
/// Java's tests also load each configuration as a static JAAS file and compare
/// the two. That half is not translated: this client reads no static JAAS
/// configuration. The three `testLoadForServer*` tests are skipped: they test
/// `loadServerContext`, the broker's, which is not translated. The parts of
/// the two allow-list tests that set the JVM system properties
/// `org.apache.kafka.allowed.login.modules` and
/// `org.apache.kafka.disallowed.login.modules` are skipped too: a Rust program
/// has no such property, so only the default list's asserts remain.
#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::common::security::jdk::app_configuration_entry::LoginModuleControlFlag;

    fn type_name(context_type: Type) -> &'static str {
        match context_type {
            Type::Client => "CLIENT",
            Type::Server => "SERVER",
        }
    }

    fn configuration_entry(context_type: Type, jaas_config_prop: Option<&str>) -> Result<AppConfigurationEntry, Error> {
        let sasl_jaas_config = jaas_config_prop.map(Password::new);
        let context = JaasContext::load(context_type, None, type_name(context_type), sasl_jaas_config.as_ref())?;
        let entries = context.configuration_entries();
        assert_eq!(entries.len(), 1);
        Ok(entries[0].clone())
    }

    fn control_flag(flag: LoginModuleControlFlag) -> &'static str {
        match flag {
            LoginModuleControlFlag::Required => "required",
            LoginModuleControlFlag::Requisite => "requisite",
            LoginModuleControlFlag::Sufficient => "sufficient",
            LoginModuleControlFlag::Optional => "optional",
        }
    }

    fn jaas_config_prop(login_module: &str, flag: LoginModuleControlFlag, options: &HashMap<String, String>) -> String {
        let mut builder = format!("{login_module} {}", control_flag(flag));
        for (key, value) in options {
            builder.push_str(&format!(" {key}={value}"));
        }
        builder.push(';');
        builder
    }

    fn check_entry(
        entry: &AppConfigurationEntry,
        login_module: &str,
        flag: LoginModuleControlFlag,
        options: &HashMap<String, String>,
    ) {
        assert_eq!(entry.get_login_module_name(), login_module);
        assert_eq!(entry.get_control_flag(), flag);
        assert_eq!(entry.get_options(), options);
    }

    fn check_configuration(login_module: &str, flag: LoginModuleControlFlag, options: &HashMap<String, String>) {
        let prop = jaas_config_prop(login_module, flag, options);
        check_configuration_prop(&prop, login_module, flag, options);
    }

    fn check_configuration_prop(
        jaas_config_prop: &str,
        login_module: &str,
        flag: LoginModuleControlFlag,
        options: &HashMap<String, String>,
    ) {
        let dynamic_entry = configuration_entry(Type::Client, Some(jaas_config_prop)).unwrap();
        check_entry(&dynamic_entry, login_module, flag, options);
    }

    /// Java only checks the class, `IllegalArgumentException`; the message is
    /// asserted too.
    fn check_invalid_configuration(jaas_config_prop: &str, message: &str) {
        let error = configuration_entry(Type::Client, Some(jaas_config_prop)).expect_err("invalid");
        assert!(error.is_local_illegal_argument_error(), "{error:?}");
        assert_eq!(error.message(), message);
    }

    fn options(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn test_config_no_options() {
        check_configuration("test.testConfigNoOptions", LoginModuleControlFlag::Required, &HashMap::new());
    }

    #[test]
    fn test_control_flag() {
        let control_flags = [
            LoginModuleControlFlag::Required,
            LoginModuleControlFlag::Requisite,
            LoginModuleControlFlag::Sufficient,
            LoginModuleControlFlag::Optional,
        ];
        let options = options(&[("propName", "propValue")]);
        for control_flag in control_flags {
            check_configuration("test.testControlFlag", control_flag, &options);
        }
    }

    #[test]
    fn test_single_option() {
        let options = options(&[("propName", "propValue")]);
        check_configuration("test.testSingleOption", LoginModuleControlFlag::Requisite, &options);
    }

    #[test]
    fn test_multiple_options() {
        let options: HashMap<String, String> =
            (0..10).map(|i| (format!("propName{i}"), format!("propValue{i}"))).collect();
        check_configuration("test.testMultipleOptions", LoginModuleControlFlag::Sufficient, &options);
    }

    #[test]
    fn test_quoted_option_value() {
        let options = options(&[("propName", "prop value"), ("propName2", "value1 = 1, value2 = 2")]);
        let config = format!(
            "test.testQuotedOptionValue required propName=\"{}\" propName2=\"{}\";",
            options["propName"], options["propName2"]
        );
        check_configuration_prop(
            &config,
            "test.testQuotedOptionValue",
            LoginModuleControlFlag::Required,
            &options,
        );
    }

    #[test]
    fn test_quoted_option_name() {
        let options = options(&[("prop name", "propValue")]);
        let config = "test.testQuotedOptionName required \"prop name\"=propValue;";
        check_configuration_prop(config, "test.testQuotedOptionName", LoginModuleControlFlag::Required, &options);
    }

    #[test]
    fn test_multiple_login_modules() {
        let mut builder = String::new();
        let module_count = 3;
        let mut module_options = HashMap::new();
        for i in 0..module_count {
            let options = options(&[("index", &format!("Index{i}")), ("module", &format!("Module{i}"))]);
            let module = jaas_config_prop(&format!("test.Module{i}"), LoginModuleControlFlag::Required, &options);
            module_options.insert(i, options);
            builder.push(' ');
            builder.push_str(&module);
        }
        let jaas_config_prop = builder;

        let client_context_name = "CLIENT";
        let configuration = JaasConfig::new(client_context_name, &jaas_config_prop).unwrap();
        let dynamic_entries = configuration.get_app_configuration_entry(client_context_name).unwrap();
        assert_eq!(dynamic_entries.len(), module_count);

        for (i, entry) in dynamic_entries.iter().enumerate() {
            check_entry(
                entry,
                &format!("test.Module{i}"),
                LoginModuleControlFlag::Required,
                &module_options[&i],
            );
        }
        // Java then writes the same entries to a static JAAS file and compares
        // them: no static configuration here. A client context takes exactly
        // one module.
        let error = JaasContext::load(Type::Client, None, "CLIENT", Some(&Password::new(jaas_config_prop)))
            .expect_err("a client context has one module");
        assert!(error.is_local_illegal_argument_error());
        assert_eq!(
            error.message(),
            "JAAS config property contains 3 login modules, should be 1 module"
        );
    }

    #[test]
    fn test_missing_login_module() {
        // Java: "Invalid login module control flag 'option1' in JAAS config".
        check_invalid_configuration(
            "  required option1=value1;",
            "Invalid login module control flag '[hidden]' in JAAS config",
        );
    }

    #[test]
    fn test_missing_control_flag() {
        check_invalid_configuration(
            "test.loginModule option1=value1;",
            "Invalid login module control flag '[hidden]' in JAAS config",
        );
    }

    #[test]
    fn test_missing_option_value() {
        // Java: "Value not specified for key 'option1' in JAAS config".
        check_invalid_configuration(
            "loginModule required option1;",
            "Value not specified for key '[hidden]' in JAAS config",
        );
    }

    #[test]
    fn test_missing_semicolon() {
        check_invalid_configuration(
            "test.testMissingSemicolon required option1=value1",
            "JAAS config entry not terminated by semi-colon",
        );
    }

    #[test]
    fn test_numeric_option_without_quotes() {
        check_invalid_configuration(
            "test.testNumericOptionWithoutQuotes required option1=3;",
            "Value not specified for key '[hidden]' in JAAS config",
        );
    }

    #[test]
    fn test_invalid_control_flag() {
        check_invalid_configuration(
            "test.testInvalidControlFlag { option1=3;",
            "Login module control flag is not available in the JAAS config",
        );
    }

    fn not_allowed_message(module: &str) -> String {
        format!(
            "{module} is not allowed. The system property 'org.apache.kafka.disallowed.login.modules' is deprecated. \
             Use the org.apache.kafka.allowed.login.modules to allow this module. \
             e.g.,-Dorg.apache.kafka.allowed.login.modules={module}"
        )
    }

    #[test]
    fn test_disallowed_login_modules_system_property() {
        // test JndiLoginModule is not allowed by default
        let jaas_config_prop1 = "com.sun.security.auth.module.JndiLoginModule required;";
        let error = configuration_entry(Type::Client, Some(jaas_config_prop1)).expect_err("JndiLoginModule");
        assert!(error.is_local_illegal_argument_error());
        assert_eq!(
            error.message(),
            not_allowed_message("com.sun.security.auth.module.JndiLoginModule")
        );

        // test LdapLoginModule is not allowed by default
        let jaas_config_prop2 = "com.sun.security.auth.module.LdapLoginModule required;";
        let error = configuration_entry(Type::Client, Some(jaas_config_prop2)).expect_err("LdapLoginModule");
        assert!(error.is_local_illegal_argument_error());
        assert_eq!(
            error.message(),
            not_allowed_message("com.sun.security.auth.module.LdapLoginModule")
        );

        // Java trims the name before comparing it.
        let error = configuration_entry(
            Type::Client,
            Some("\"  com.sun.security.auth.module.JndiLoginModule \" required;"),
        )
        .expect_err("trimmed JndiLoginModule");
        assert_eq!(
            error.message(),
            not_allowed_message("com.sun.security.auth.module.JndiLoginModule")
        );

        // Java's `String.trim()` strips a leading U+0001, so the module is
        // refused...
        let error = configuration_entry(
            Type::Client,
            Some("\"\u{1}com.sun.security.auth.module.JndiLoginModule\" required;"),
        )
        .expect_err("JndiLoginModule after U+0001");
        assert_eq!(
            error.message(),
            not_allowed_message("com.sun.security.auth.module.JndiLoginModule")
        );
        // ...but not a trailing U+00A0, which is not refused here (the module
        // then fails to load, as no such login module exists).
        configuration_entry(
            Type::Client,
            Some("\"com.sun.security.auth.module.JndiLoginModule\u{a0}\" required;"),
        )
        .expect("JndiLoginModule followed by U+00A0 is not on the list");

        // Java's remaining asserts load server contexts or set the system
        // property; neither exists here.
    }

    #[test]
    fn test_allowed_login_modules_system_property() {
        let ldap = AppConfigurationEntry::new(
            "com.ibm.security.auth.module.LdapLoginModule".to_owned(),
            LoginModuleControlFlag::Required,
            HashMap::new(),
        )
        .unwrap();
        let jndi = AppConfigurationEntry::new(
            "com.sun.security.auth.module.JndiLoginModule".to_owned(),
            LoginModuleControlFlag::Required,
            HashMap::new(),
        )
        .unwrap();
        //  default
        JaasContext::return_if_login_module_is_not_allowed(&ldap).unwrap();
        let error = JaasContext::return_if_login_module_is_not_allowed(&jndi).expect_err("jndi");
        assert!(
            error
                .message()
                .contains("The system property 'org.apache.kafka.disallowed.login.modules' is deprecated.")
        );
        // Java's remaining asserts set the system properties.
    }

    #[test]
    fn test_numeric_option_with_quotes() {
        let options = options(&[("option1", "3")]);
        let config = "test.testNumericOptionWithQuotes required option1=\"3\";";
        check_configuration_prop(
            config,
            "test.testNumericOptionWithQuotes",
            LoginModuleControlFlag::Required,
            &options,
        );
    }

    // Rust-only tests below.

    fn sasl_configs(jaas: Option<&str>) -> SaslConfigs {
        SaslConfigs { jaas_config: jaas.map(Password::new), ..SaslConfigs::default() }
    }

    #[test]
    fn test_load_client_context() {
        let context = JaasContext::load_client_context(&sasl_configs(Some(
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\";",
        )))
        .unwrap();
        assert_eq!(context.name(), "KafkaClient");
        assert_eq!(context.r#type(), Type::Client);
        assert!(context.dynamic_jaas_config().is_some());
        assert_eq!(
            context
                .configuration()
                .get_app_configuration_entry("KafkaClient")
                .unwrap()
                .len(),
            1
        );
        let entries = context.configuration_entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].get_login_module_name(),
            "org.apache.kafka.common.security.plain.PlainLoginModule"
        );
        assert_eq!(entries[0].get_options().len(), 2);
    }

    /// Without `sasl.jaas.config` Java falls back to the static JAAS
    /// configuration, which this client does not read: Java's error for an
    /// unset `java.security.auth.login.config`.
    #[test]
    fn test_without_jaas_config_the_context_is_not_found() {
        let error = JaasContext::load_client_context(&sasl_configs(None)).expect_err("no context");
        assert!(error.is_local_illegal_argument_error());
        assert_eq!(
            error.message(),
            "Could not find a 'KafkaClient' entry in the JAAS configuration. System property \
             'java.security.auth.login.config' is not set"
        );

        let error = JaasContext::load(Type::Server, Some("plaintext.KafkaServer"), "KafkaServer", None)
            .expect_err("no context");
        assert_eq!(
            error.message(),
            "Could not find a 'KafkaServer' or 'plaintext.KafkaServer' entry in the JAAS configuration. System \
             property 'java.security.auth.login.config' is not set"
        );
    }

    /// An empty `sasl.jaas.config` is set, as in Java, so it is parsed and
    /// fails.
    #[test]
    fn test_empty_jaas_config_fails() {
        let error = JaasContext::load_client_context(&sasl_configs(Some(""))).expect_err("empty");
        assert!(error.is_local_illegal_argument_error());
        assert_eq!(error.message(), "Login module not specified in JAAS config");
    }

    #[test]
    fn test_new_with_unknown_context_name() {
        let configuration = JaasConfig::new("KafkaClient", "x required;").unwrap();
        let error = JaasContext::new("Other", Type::Client, configuration, None).expect_err("unknown name");
        assert!(error.is_local_illegal_argument_error());
        assert_eq!(error.message(), "Could not find a 'Other' entry in this JAAS configuration.");
    }

    #[test]
    fn test_config_entry_option() {
        let configuration = JaasConfig::new("C", "a required k=a1 x=ax; b optional k=b1 y=by;").unwrap();
        let entries = configuration.get_app_configuration_entry("C").unwrap();
        assert_eq!(JaasContext::config_entry_option(entries, "k", None), Some("a1"));
        assert_eq!(JaasContext::config_entry_option(entries, "y", None), Some("by"));
        assert_eq!(JaasContext::config_entry_option(entries, "k", Some("b")), Some("b1"));
        assert_eq!(JaasContext::config_entry_option(entries, "x", Some("b")), None);
        assert_eq!(JaasContext::config_entry_option(entries, "k", Some("c")), None);
        assert_eq!(JaasContext::config_entry_option(entries, "z", None), None);
    }

    /// No JAAS error and no `Debug` of a context prints a credential.
    #[test]
    fn test_no_secret_is_printed() {
        let malformed = [
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" \
             password=\"made-up\nS3cr3t\";",
            "org.apache.kafka.common.security.plain.PlainLoginModule made-up-S3cr3t;",
            "org.apache.kafka.common.security.plain.PlainLoginModule required password=made-up-S3cr3t",
        ];
        for jaas in malformed {
            let error = JaasContext::load_client_context(&sasl_configs(Some(jaas))).expect_err("malformed");
            for rendered in [error.message().to_owned(), error.to_string(), format!("{error:?}")] {
                assert!(!rendered.contains("S3cr3t"), "a JAAS error printed a secret");
            }
        }

        let context = JaasContext::load_client_context(&sasl_configs(Some(
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"made-up-user\" \
             password=\"made-up-S3cr3t\";",
        )))
        .unwrap();
        for rendered in [format!("{context:?}"), format!("{context:#?}")] {
            assert!(!rendered.contains("made-up"), "a context printed a credential");
            assert!(rendered.contains("KafkaClient"));
        }
    }
}
