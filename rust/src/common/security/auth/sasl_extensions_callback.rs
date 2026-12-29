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

//! Translated from `org.apache.kafka.common.security.auth.SaslExtensionsCallback`.

use std::sync::Arc;

use super::SaslExtensions;

/// Optional callback used for SASL mechanisms if any extensions need to be set
/// in the SASL exchange.
///
/// # Translation notes
///
/// Java's class is `@InterfaceAudience.Public`; it stays crate-private until
/// the public login and callback surface is designed. The extensions are
/// shared, as Java shares the object it hands out of the subject.
#[doc(alias = "org.apache.kafka.common.security.auth.SaslExtensionsCallback")]
#[derive(Debug)]
pub(crate) struct SaslExtensionsCallback {
    extensions: Arc<SaslExtensions>,
}

impl Default for SaslExtensionsCallback {
    fn default() -> Self {
        Self { extensions: Arc::new(SaslExtensions::empty()) }
    }
}

impl SaslExtensionsCallback {
    /// Returns always non-null `SaslExtensions` consisting of the extension
    /// names and values that are sent by the client to the server in the
    /// initial client SASL authentication message. The default value is
    /// `SaslExtensions::empty` so that if this callback is unhandled the client
    /// will see a non-null value.
    #[doc(alias = "org.apache.kafka.common.security.auth.SaslExtensionsCallback#extensions")]
    #[cfg_attr(not(test), expect(dead_code, reason = "the OAUTHBEARER client reads the extensions"))]
    pub(crate) fn extensions(&self) -> &Arc<SaslExtensions> {
        &self.extensions
    }

    /// Sets the SASL extensions on this callback.
    ///
    /// # Arguments
    ///
    /// - `extensions` - the mandatory extensions to set
    #[doc(alias = "org.apache.kafka.common.security.auth.SaslExtensionsCallback#extensions")]
    pub(crate) fn set_extensions(&mut self, extensions: Arc<SaslExtensions>) {
        self.extensions = extensions;
    }
}
