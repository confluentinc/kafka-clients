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

//! Translated from `org.apache.kafka.common.security.auth.Login`.

use std::sync::Arc;

use crate::common::Error;
use crate::common::config::SaslConfigs;
use crate::common::security::JaasConfig;
use crate::common::security::auth::AuthenticateCallbackHandler;
use crate::common::security::jdk::{LoginContext, Subject};

/// Login interface for authentication.
///
/// # Translation notes
///
/// Java's interface is `@InterfaceAudience.Public`; it stays crate-private
/// until the public login and callback surface is designed. `login` is
/// synchronous: the logins translated so far only copy options into the
/// subject.
#[doc(alias = "org.apache.kafka.common.security.auth.Login")]
pub(crate) trait Login: Send + Sync {
    /// Configures this login instance.
    ///
    /// # Arguments
    ///
    /// - `configs` - Key-value pairs containing the parsed configuration
    ///   options of the client or broker. Note that these are the Kafka
    ///   configuration options and not the JAAS configuration options. The JAAS
    ///   options may be obtained from `jaas_configuration`.
    /// - `context_name` - JAAS context name for this login which may be used to
    ///   obtain the login context from `jaas_configuration`.
    /// - `jaas_configuration` - JAAS configuration containing the login context
    ///   named `context_name`.
    /// - `login_callback_handler` - Login callback handler instance to use for
    ///   this Login.
    #[doc(alias = "org.apache.kafka.common.security.auth.Login#configure")]
    fn configure(
        &mut self,
        configs: &SaslConfigs,
        context_name: &str,
        jaas_configuration: &JaasConfig,
        login_callback_handler: Arc<dyn AuthenticateCallbackHandler>,
    );

    /// Performs login for each login module specified for the login context of
    /// this instance.
    ///
    /// # Errors
    ///
    /// The login failed: the JDK's `LoginException`, an `Error::is_kafka_error`
    /// error.
    #[doc(alias = "org.apache.kafka.common.security.auth.Login#login")]
    fn login(&mut self) -> Result<&LoginContext, Error>;

    /// Returns the authenticated subject of this login context.
    #[doc(alias = "org.apache.kafka.common.security.auth.Login#subject")]
    fn subject(&self) -> Subject;

    /// Returns the service name to be used for SASL.
    #[doc(alias = "org.apache.kafka.common.security.auth.Login#serviceName")]
    fn service_name(&self) -> &str;

    /// Closes this instance.
    #[doc(alias = "org.apache.kafka.common.security.auth.Login#close")]
    fn close(&mut self);
}
