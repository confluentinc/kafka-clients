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

//! Translated from `org.apache.kafka.common.security.scram.ScramExtensionsCallback`.

use std::collections::HashMap;
use std::sync::Arc;

/// Optional callback used for SCRAM mechanisms if any extensions need to be set
/// in the SASL/SCRAM exchange.
///
/// # Translation notes
///
/// Java's class is `@InterfaceAudience.Public`; it stays crate-private until
/// the public login and callback surface is designed. The map is shared, as
/// Java shares the unmodifiable map it hands out of the subject.
#[doc(alias = "org.apache.kafka.common.security.scram.ScramExtensionsCallback")]
#[derive(Debug, Default)]
pub(crate) struct ScramExtensionsCallback {
    extensions: Arc<HashMap<String, String>>,
}

impl ScramExtensionsCallback {
    /// Returns map of the extension names and values that are sent by the
    /// client to the server in the initial client SCRAM authentication message.
    /// Default is an empty unmodifiable map.
    #[doc(alias = "org.apache.kafka.common.security.scram.ScramExtensionsCallback#extensions")]
    #[cfg_attr(not(test), expect(dead_code, reason = "the SCRAM client reads the extensions"))]
    pub(crate) fn extensions(&self) -> &HashMap<String, String> {
        &self.extensions
    }

    /// Sets the SCRAM extensions on this callback. Maps passed in should be
    /// unmodifiable.
    #[doc(alias = "org.apache.kafka.common.security.scram.ScramExtensionsCallback#extensions")]
    pub(crate) fn set_extensions(&mut self, extensions: Arc<HashMap<String, String>>) {
        self.extensions = extensions;
    }
}
