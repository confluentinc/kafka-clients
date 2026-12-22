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

//! The JAAS-related constants of `org.apache.kafka.common.security.JaasUtils`.

/// The JAAS-related constants of Kafka's login code.
///
/// Java's class is not `@InterfaceAudience.Public`, so it is crate-private
/// (CLAUDE.md §2). The three system-property names are kept for the messages
/// `JaasContext` builds from them: a Rust program cannot set a JVM system
/// property, and nothing replaces them.
#[doc(alias = "org.apache.kafka.common.security.JaasUtils")]
pub(crate) struct JaasUtils;

impl JaasUtils {
    /// The JVM system property naming a static JAAS configuration file.
    pub(crate) const JAVA_LOGIN_CONFIG_PARAM: &str = "java.security.auth.login.config";
    /// The JVM system property listing the login modules a configuration may
    /// not name (deprecated in Java since 4.2).
    pub(crate) const DISALLOWED_LOGIN_MODULES_CONFIG: &str = "org.apache.kafka.disallowed.login.modules";
    /// The JVM system property listing the only login modules a configuration
    /// may name.
    pub(crate) const ALLOWED_LOGIN_MODULES_CONFIG: &str = "org.apache.kafka.allowed.login.modules";
    /// The login modules refused when neither system property is set
    /// (deprecated in Java since 4.2).
    pub(crate) const DISALLOWED_LOGIN_MODULES_DEFAULT: &str =
        "com.sun.security.auth.module.JndiLoginModule,com.sun.security.auth.module.LdapLoginModule";
    /// The JAAS option naming the Kerberos service.
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) const SERVICE_NAME: &str = "serviceName";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_constants() {
        assert_eq!(JaasUtils::JAVA_LOGIN_CONFIG_PARAM, "java.security.auth.login.config");
        assert_eq!(
            JaasUtils::DISALLOWED_LOGIN_MODULES_CONFIG,
            "org.apache.kafka.disallowed.login.modules"
        );
        assert_eq!(
            JaasUtils::ALLOWED_LOGIN_MODULES_CONFIG,
            "org.apache.kafka.allowed.login.modules"
        );
        assert_eq!(
            JaasUtils::DISALLOWED_LOGIN_MODULES_DEFAULT,
            "com.sun.security.auth.module.JndiLoginModule,com.sun.security.auth.module.LdapLoginModule"
        );
        assert_eq!(JaasUtils::SERVICE_NAME, "serviceName");
    }
}
