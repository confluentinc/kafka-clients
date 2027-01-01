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

//! Authentication for Kafka channels.
//!
//! Translated from `org.apache.kafka.common.network.Authenticator`.
//!
//! For security protocols PLAINTEXT and SSL, authentication is a no-op since no
//! further authentication needs to be done. For SASL_PLAINTEXT and SASL_SSL,
//! this would perform the SASL authentication.

use super::NetworkReceive;
use super::ReauthenticationContext;
use super::TransportLayer;
use crate::common::requests::ApiVersionsResponse;

use std::future::Future;
use std::io;
use std::pin::Pin;

/// Authentication interface for Kafka channels.
///
/// Translated from the Java `Authenticator` interface.
///
/// Re-authentication methods have default no-op implementations since they only
/// apply to SASL connections. The `principal` and `principal_serde` methods from
/// the Java interface are omitted because they require `KafkaPrincipal` and
/// `KafkaPrincipalBuilder` which are server-side constructs not needed for the
/// client-only PLAINTEXT path.
#[doc(alias = "org.apache.kafka.common.network.Authenticator")]
pub trait Authenticator: Send + Sync {
    /// Implements any authentication mechanism.
    ///
    /// For security protocols PLAINTEXT and SSL, this is a no-op.
    /// For SASL_PLAINTEXT and SASL_SSL, this performs the SASL authentication.
    ///
    /// The `transport` parameter provides access to the underlying transport
    /// layer for SASL authenticators that need to read/write during authentication.
    ///
    /// # Errors
    ///
    /// Returns an error if authentication fails due to invalid credentials or
    /// other security configuration errors, or if read/write fails due to an
    /// I/O error.
    #[doc(alias = "org.apache.kafka.common.network.Authenticator#authenticate")]
    fn authenticate<'a>(
        &'a mut self,
        transport: &'a mut (dyn TransportLayer + Send),
    ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>>;

    /// Perform any processing related to authentication failure.
    ///
    /// This is invoked when the channel is about to be closed because of an
    /// authentication error thrown from a prior `authenticate()` call.
    ///
    /// Default implementation is a no-op.
    #[doc(alias = "org.apache.kafka.common.network.Authenticator#handleAuthenticationFailure")]
    fn handle_authentication_failure(&mut self) -> io::Result<()> {
        Ok(())
    }

    /// Returns `true` if authentication is complete.
    #[doc(alias = "org.apache.kafka.common.network.Authenticator#complete")]
    fn complete(&self) -> bool;

    /// Begins re-authentication. Uses transport layer to read or write tokens as
    /// is done for [`authenticate`](Self::authenticate). For security protocols
    /// PLAINTEXT and SSL, this is a no-op since re-authentication does not
    /// apply/is not supported, respectively. For SASL_PLAINTEXT and SASL_SSL,
    /// this performs a SASL authentication. Any in-flight responses from prior
    /// requests can/will be read and collected for later processing as
    /// required. There must not be partially sent requests; any request queued
    /// for writing (for which zero bytes have been sent) remains queued until
    /// after re-authentication succeeds.
    ///
    /// The `transport` parameter is the channel's transport layer, which Java's
    /// authenticator holds as a field.
    ///
    /// # Errors
    ///
    /// Returns an error if authentication fails due to invalid credentials or
    /// other security configuration errors, or if read/write fails due to an
    /// I/O error.
    ///
    /// Default implementation is a no-op.
    #[doc(alias = "org.apache.kafka.common.network.Authenticator#reauthenticate")]
    fn reauthenticate<'a>(
        &'a mut self,
        reauthentication_context: ReauthenticationContext,
        transport: &'a mut (dyn TransportLayer + Send),
    ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
        let _ = (reauthentication_context, transport);
        Box::pin(async { Ok(()) })
    }

    /// The `ApiVersionsResponse` of the channel's original authentication, if
    /// this authenticator took part in it: the one it received, or, once it
    /// re-authenticated the channel, the one it took over.
    ///
    /// A re-authenticating SASL client authenticator reads it from the
    /// previous authenticator, as Java's
    /// `previousSaslClientAuthenticator.reauthInfo.apiVersionsResponse()` does
    /// after a cast, which a trait object cannot make. Not a method of Java's
    /// interface.
    ///
    /// Default implementation returns `None`.
    fn api_versions_response(&self) -> Option<&ApiVersionsResponse> {
        None
    }

    /// Return the session expiration time, if any.
    ///
    /// The value is in nanoseconds as per `Time::nanoseconds`. This value may be non-null
    /// only on the server-side.
    ///
    /// Default implementation returns `None`.
    #[doc(alias = "org.apache.kafka.common.network.Authenticator#serverSessionExpirationTimeNanos")]
    fn server_session_expiration_time_nanos(&self) -> Option<i64> {
        None
    }

    /// Return the time on or after which a client should re-authenticate this
    /// session, if any.
    ///
    /// The value is in nanoseconds. This value may be non-null only on the
    /// client-side.
    ///
    /// Default implementation returns `None`.
    #[doc(alias = "org.apache.kafka.common.network.Authenticator#clientSessionReauthenticationTimeNanos")]
    fn client_session_reauthentication_time_nanos(&self) -> Option<i64> {
        None
    }

    /// Return the number of milliseconds that elapsed while re-authenticating
    /// this session from the perspective of this instance, if applicable.
    ///
    /// Default implementation returns `None`.
    #[doc(alias = "org.apache.kafka.common.network.Authenticator#reauthenticationLatencyMs")]
    fn reauthentication_latency_ms(&self) -> Option<u64> {
        None
    }

    /// Return the next client-side `NetworkReceive` response that arrived during
    /// re-authentication that is unrelated to re-authentication, if any.
    ///
    /// Default implementation returns `None`.
    #[doc(alias = "org.apache.kafka.common.network.Authenticator#pollResponseReceivedDuringReauthentication")]
    fn poll_response_received_during_reauthentication(&mut self) -> Option<NetworkReceive> {
        None
    }

    /// Return `true` if this is a server-side authenticator and the connected
    /// client has indicated that it supports re-authentication.
    ///
    /// Default implementation returns `false`.
    #[doc(alias = "org.apache.kafka.common.network.Authenticator#connectedClientSupportsReauthentication")]
    fn connected_client_supports_reauthentication(&self) -> bool {
        false
    }

    /// Close the authenticator and release any resources.
    fn close(&mut self);
}

/// Plaintext authenticator that performs no authentication.
///
/// This corresponds to the inner `PlaintextAuthenticator` class in
/// `PlaintextChannelBuilder.java`. For PLAINTEXT connections, authentication
/// is a no-op since data is sent and received without encryption or
/// authentication.
#[non_exhaustive]
pub struct PlaintextAuthenticator;

impl PlaintextAuthenticator {
    /// Creates a new `PlaintextAuthenticator`.
    pub fn new() -> Self {
        Self
    }
}

impl Default for PlaintextAuthenticator {
    fn default() -> Self {
        Self::new()
    }
}

impl Authenticator for PlaintextAuthenticator {
    fn authenticate<'a>(
        &'a mut self,
        _transport: &'a mut (dyn TransportLayer + Send),
    ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn complete(&self) -> bool {
        true
    }

    fn close(&mut self) {
        // no-op
    }
}
