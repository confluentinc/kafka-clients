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

//! Stand-ins for `javax.security.auth.callback.CallbackHandler` and
//! `javax.security.auth.callback.UnsupportedCallbackException`.

use crate::common::Error;

use super::Callback;
use super::Subject;

/// Answers the callbacks of a login module or a SASL client.
///
/// It stands in for `javax.security.auth.callback.CallbackHandler`. Java's
/// handlers read the subject of the calling context
/// (`Subject.current()`, set by `Subject.callAs`); Rust has no such context,
/// so the subject the caller runs as is passed to `handle`, `None` where Java
/// runs as no subject.
pub(crate) trait CallbackHandler: Send + Sync {
    /// Answers `callbacks`, in order.
    ///
    /// # Arguments
    ///
    /// - `callbacks` - the callbacks to answer
    /// - `subject` - the subject the caller runs as, if any
    ///
    /// # Errors
    ///
    /// A callback the handler does not support: the JDK's
    /// `UnsupportedCallbackException`, which has no class in this crate, so it
    /// is an `Error::is_kafka_error` error with the handler's message.
    fn handle(&self, callbacks: &mut [Callback], subject: Option<&Subject>) -> Result<(), Error>;
}

/// The error for a callback a handler does not support, Java's
/// `new UnsupportedCallbackException(callback, message)`.
pub(crate) fn unsupported_callback(message: &str) -> Error {
    Error::kafka_message(message)
}
