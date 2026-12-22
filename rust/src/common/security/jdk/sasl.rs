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

//! A stand-in for `javax.security.sasl.Sasl`.

use std::collections::BTreeMap;
use std::fmt;

use crate::common::Error;
use crate::common::config::config_def::ParsedValue;

use super::CallbackHandler;
use super::PlainClient;
use super::SaslClient;
use super::Subject;

/// Creates SASL clients.
///
/// It stands in for `javax.security.sasl.Sasl`, written from the JDK's
/// documentation. Java looks the mechanism up among the registered security
/// providers; this crate's clients are fixed: `PLAIN`, written from RFC 4616
/// as the JDK's own `PlainClient` is. A mechanism a later client adds is added
/// here.
pub(crate) struct Sasl;

impl Sasl {
    /// A client for the first of `mechanisms` that has one, or `None` when none
    /// has.
    ///
    /// # Arguments
    ///
    /// - `mechanisms` - the mechanisms to try, in order
    /// - `authorization_id` - the id to act as, if any
    /// - `protocol` - the service name
    /// - `server_name` - the server's host name
    /// - `props` - mechanism properties: the client's configuration
    /// - `cbh` - the handler the client asks for credentials
    /// - `subject` - the subject the caller runs as, Java's current subject
    ///
    /// # Errors
    ///
    /// The client could not be created: the JDK's `SaslException`, an
    /// `Error::is_kafka_error` error.
    pub(crate) fn create_sasl_client(
        mechanisms: &[&str],
        authorization_id: Option<&str>,
        _protocol: &str,
        _server_name: &str,
        _props: &BTreeMap<String, Option<ParsedValue>>,
        cbh: &dyn CallbackHandler,
        subject: Option<&Subject>,
    ) -> Result<Option<Box<dyn SaslClient>>, Error> {
        for mechanism in mechanisms {
            if *mechanism == PlainClient::MECHANISM {
                return PlainClient::create(authorization_id, cbh, subject)
                    .map(|client| Some(Box::new(client) as Box<dyn SaslClient>));
            }
        }
        Ok(None)
    }
}

impl fmt::Debug for Sasl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sasl")
    }
}
