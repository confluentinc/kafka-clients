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

//! A stand-in for `javax.security.sasl.AuthorizeCallback`.

/// Asks a callback handler whether an authenticated id may act as an
/// authorization id.
///
/// It stands in for `javax.security.sasl.AuthorizeCallback`, written from the
/// JDK's documentation.
#[derive(Debug, Clone)]
pub(crate) struct AuthorizeCallback {
    authentication_id: String,
    authorization_id: String,
    authorized: bool,
    authorized_id: Option<String>,
}

impl AuthorizeCallback {
    /// A callback for `authentication_id` acting as `authorization_id`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "`SaslClientCallbackHandler::handle` answers it; no SASL client in this crate builds one yet"
        )
    )]
    pub(crate) fn new(authentication_id: &str, authorization_id: &str) -> Self {
        Self {
            authentication_id: authentication_id.to_owned(),
            authorization_id: authorization_id.to_owned(),
            authorized: false,
            authorized_id: None,
        }
    }

    /// The authenticated id.
    pub(crate) fn get_authentication_id(&self) -> &str {
        &self.authentication_id
    }

    /// The id to act as.
    pub(crate) fn get_authorization_id(&self) -> &str {
        &self.authorization_id
    }

    /// Whether the handler authorized it.
    pub(crate) fn is_authorized(&self) -> bool {
        self.authorized
    }

    /// Sets whether it is authorized.
    pub(crate) fn set_authorized(&mut self, authorized: bool) {
        self.authorized = authorized;
    }

    /// The id the handler authorized, if any; the authorization id when none
    /// was set, as the JDK answers.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "no SASL client in this crate builds an authorize callback yet")
    )]
    pub(crate) fn get_authorized_id(&self) -> Option<&str> {
        if self.authorized {
            Some(self.authorized_id.as_deref().unwrap_or(&self.authorization_id))
        } else {
            None
        }
    }

    /// Sets the authorized id.
    pub(crate) fn set_authorized_id(&mut self, authorized_id: &str) {
        self.authorized_id = Some(authorized_id.to_owned());
    }
}
