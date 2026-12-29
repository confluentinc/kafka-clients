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

//! Translated from `org.apache.kafka.common.security.auth.AuthenticateCallbackHandler`.

use crate::common::config::SaslConfigs;
use crate::common::security::jdk::{AppConfigurationEntry, CallbackHandler};

/// Callback handler for SASL-based authentication.
///
/// # Translation notes
///
/// Java's interface is `@InterfaceAudience.Public`; it stays crate-private
/// until the public login and callback surface is designed. A handler is
/// configured before it is shared, so `configure` takes `&mut self`; it is
/// then shared by the login and the authenticators, so `close` takes `&self`.
#[doc(alias = "org.apache.kafka.common.security.auth.AuthenticateCallbackHandler")]
pub(crate) trait AuthenticateCallbackHandler: CallbackHandler {
    /// Configures this callback handler for the specified SASL mechanism.
    ///
    /// # Arguments
    ///
    /// - `configs` - Key-value pairs containing the parsed configuration
    ///   options of the client or broker. Note that these are the Kafka
    ///   configuration options and not the JAAS configuration options. JAAS
    ///   config options may be obtained from `jaas_config_entries` for
    ///   callbacks which obtain some configs from the JAAS configuration.
    /// - `sasl_mechanism` - Negotiated SASL mechanism. For clients, this is the
    ///   SASL mechanism configured for the client.
    /// - `jaas_config_entries` - JAAS configuration entries from the JAAS login
    ///   context. This list contains a single entry for clients.
    #[doc(alias = "org.apache.kafka.common.security.auth.AuthenticateCallbackHandler#configure")]
    fn configure(&mut self, configs: &SaslConfigs, sasl_mechanism: &str, jaas_config_entries: &[AppConfigurationEntry]);

    /// Closes this instance.
    #[doc(alias = "org.apache.kafka.common.security.auth.AuthenticateCallbackHandler#close")]
    fn close(&self);
}
