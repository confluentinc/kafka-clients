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

//! A stand-in for `javax.security.auth.callback.NameCallback`.

/// Asks a callback handler for a name, such as a SASL authentication id.
///
/// It stands in for `javax.security.auth.callback.NameCallback`, written from
/// the JDK's documentation: an optional default name, and the name the handler
/// sets. The JDK's prompt is left out because nothing in this crate shows a
/// prompt.
#[derive(Debug, Clone, Default)]
pub(crate) struct NameCallback {
    default_name: Option<String>,
    name: Option<String>,
}

impl NameCallback {
    /// A callback with no default name.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// A callback with `default_name`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "`SaslClientCallbackHandler::handle` reads the default; no SASL client in this crate passes one yet"
        )
    )]
    pub(crate) fn with_default_name(default_name: &str) -> Self {
        Self { default_name: Some(default_name.to_owned()), name: None }
    }

    /// The default name, if any.
    pub(crate) fn get_default_name(&self) -> Option<&str> {
        self.default_name.as_deref()
    }

    /// Sets the name, `None` for none.
    pub(crate) fn set_name(&mut self, name: Option<String>) {
        self.name = name;
    }

    /// The name the handler set, if any.
    pub(crate) fn get_name(&self) -> Option<&str> {
        self.name.as_deref()
    }
}
