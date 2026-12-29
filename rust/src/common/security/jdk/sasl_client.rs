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

//! A stand-in for `javax.security.sasl.SaslClient`.

use crate::common::Error;

/// The client side of one SASL exchange.
///
/// It stands in for `javax.security.sasl.SaslClient`, written from the JDK's
/// documentation, with the methods Kafka's `SaslClientAuthenticator` calls. It
/// is `Send + Sync` because the authenticator holding it is. A client never
/// blocks or awaits: the authenticator calls it from the network task.
///
/// A response holds credentials, so it is never logged or put in an error.
pub(crate) trait SaslClient: Send + Sync {
    /// Whether the mechanism sends a response before any challenge.
    fn has_initial_response(&self) -> bool;

    /// The response to `challenge`, `None` for none.
    ///
    /// # Errors
    ///
    /// The challenge cannot be answered: the JDK's `SaslException`, which has
    /// no class in this crate, so it is an `Error::is_kafka_error` error, or
    /// the exchange is already complete, an
    /// `Error::is_local_illegal_state_error` error.
    fn evaluate_challenge(&mut self, challenge: &[u8]) -> Result<Option<Vec<u8>>, Error>;

    /// Whether the exchange is complete.
    fn is_complete(&self) -> bool;

    /// Releases the client's resources and credentials.
    fn dispose(&mut self);
}
