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

//! A stand-in for `javax.security.sasl.RealmCallback`.

/// Asks a callback handler for a SASL realm.
///
/// It stands in for `javax.security.sasl.RealmCallback`, a text input
/// callback, written from the JDK's documentation: an optional default text,
/// and the text the handler sets. The JDK's prompt is left out because nothing
/// in this crate shows a prompt.
#[derive(Debug, Clone, Default)]
pub(crate) struct RealmCallback {
    default_text: Option<String>,
    text: Option<String>,
}

impl RealmCallback {
    /// A callback with no default text.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "`SaslClientCallbackHandler::handle` answers it; no SASL client in this crate builds one yet"
        )
    )]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// A callback with `default_text`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "`SaslClientCallbackHandler::handle` answers it; no SASL client in this crate builds one yet"
        )
    )]
    pub(crate) fn with_default_text(default_text: &str) -> Self {
        Self { default_text: Some(default_text.to_owned()), text: None }
    }

    /// The default text, if any.
    pub(crate) fn get_default_text(&self) -> Option<&str> {
        self.default_text.as_deref()
    }

    /// Sets the text, `None` for none.
    pub(crate) fn set_text(&mut self, text: Option<String>) {
        self.text = text;
    }

    /// The text the handler set, if any.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "no SASL client in this crate builds a realm callback yet")
    )]
    pub(crate) fn get_text(&self) -> Option<&str> {
        self.text.as_deref()
    }
}
