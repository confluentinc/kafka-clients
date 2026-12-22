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

//! A stand-in for `javax.security.auth.callback.Callback`.

use crate::common::security::auth::SaslExtensionsCallback;
use crate::common::security::scram::ScramExtensionsCallback;

use super::AuthorizeCallback;
use super::NameCallback;
use super::PasswordCallback;
use super::RealmCallback;

/// One request a login module or a SASL client makes of a callback handler.
///
/// It stands in for `javax.security.auth.callback.Callback`, an interface Java
/// tests with `instanceof`. Rust has no such test on a trait object, so the
/// callbacks Kafka's handlers know are one closed enum: the JDK's name,
/// password, realm and authorize callbacks, and Kafka's two extension
/// callbacks.
#[derive(Debug)]
pub(crate) enum Callback {
    /// `javax.security.auth.callback.NameCallback`.
    Name(NameCallback),
    /// `javax.security.auth.callback.PasswordCallback`.
    Password(PasswordCallback),
    /// `javax.security.sasl.RealmCallback`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "`SaslClientCallbackHandler::handle` answers it; no SASL client in this crate builds one yet"
        )
    )]
    Realm(RealmCallback),
    /// `javax.security.sasl.AuthorizeCallback`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "`SaslClientCallbackHandler::handle` answers it; no SASL client in this crate builds one yet"
        )
    )]
    Authorize(AuthorizeCallback),
    /// Kafka's `SaslExtensionsCallback`.
    #[cfg_attr(not(test), expect(dead_code, reason = "the OAUTHBEARER client asks for extensions"))]
    SaslExtensions(SaslExtensionsCallback),
    /// Kafka's `ScramExtensionsCallback`.
    #[cfg_attr(not(test), expect(dead_code, reason = "the SCRAM client asks for extensions"))]
    ScramExtensions(ScramExtensionsCallback),
}
