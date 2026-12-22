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

//! The SASL `PLAIN` client of RFC 4616.

use std::fmt;

use crate::common::Error;
use crate::common::config::types::Password;

use super::Callback;
use super::CallbackHandler;
use super::NameCallback;
use super::PasswordCallback;
use super::SaslClient;
use super::Subject;

/// The client side of the `PLAIN` mechanism (RFC 4616).
///
/// Java uses the JDK's `PlainClient`, which Kafka has no source of, so this is
/// written from RFC 4616, and checked against JDK 17 for the messages. Its one
/// response is the authorization id (empty when there is none), NUL, the
/// authentication id, NUL, the password, in UTF-8. It sends it before any
/// challenge and is then complete.
///
/// The password is a [`Password`] and the `Debug` hides it; the response holds
/// it in plaintext, so it is never logged or put in an error.
pub(crate) struct PlainClient {
    completed: bool,
    authorization_id: Option<String>,
    authentication_id: String,
    password: Option<Password>,
}

impl PlainClient {
    /// The mechanism's name.
    pub(crate) const MECHANISM: &str = "PLAIN";

    /// A client acting as `authorization_id`, its authentication id and
    /// password asked of `cbh` through a name and a password callback, as the
    /// JDK's factory asks.
    ///
    /// # Errors
    ///
    /// - `cbh` fails: "Cannot get userid/password", caused by its error;
    /// - no authentication id or no password: "PLAIN: authorization ID and
    ///   password must be specified".
    ///
    /// Each is the JDK's `SaslException`, an `Error::is_kafka_error` error.
    pub(crate) fn create(
        authorization_id: Option<&str>,
        cbh: &dyn CallbackHandler,
        subject: Option<&Subject>,
    ) -> Result<Self, Error> {
        let mut callbacks = [
            Callback::Name(NameCallback::new()),
            Callback::Password(PasswordCallback::new()),
        ];
        if let Err(error) = cbh.handle(&mut callbacks, subject) {
            return Err(Error::kafka_message_source("Cannot get userid/password", error));
        }
        let [Callback::Name(name), Callback::Password(password)] = &mut callbacks else {
            unreachable!("the array is built just above");
        };
        let authentication_id = name.get_name().map(str::to_owned);
        let password_value = password.get_password().cloned();
        password.clear_password();
        match (authentication_id, password_value) {
            (Some(authentication_id), Some(password)) => Ok(Self {
                completed: false,
                authorization_id: authorization_id.map(str::to_owned),
                authentication_id,
                password: Some(password),
            }),
            _ => Err(Error::kafka_message("PLAIN: authorization ID and password must be specified")),
        }
    }
}

impl SaslClient for PlainClient {
    fn has_initial_response(&self) -> bool {
        true
    }

    fn evaluate_challenge(&mut self, _challenge: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        if self.completed {
            return Err(Error::local_illegal_state("PLAIN authentication already completed"));
        }
        self.completed = true;
        let authorization_id = self.authorization_id.as_deref().unwrap_or("").as_bytes();
        let authentication_id = self.authentication_id.as_bytes();
        let password = self.password.as_ref().map(Password::value).unwrap_or("").as_bytes();
        let mut response =
            Vec::with_capacity(authorization_id.len() + 1 + authentication_id.len() + 1 + password.len());
        response.extend_from_slice(authorization_id);
        response.push(0);
        response.extend_from_slice(authentication_id);
        response.push(0);
        response.extend_from_slice(password);
        // The JDK clears its copy of the password once the response is built.
        self.password = None;
        Ok(Some(response))
    }

    fn is_complete(&self) -> bool {
        self.completed
    }

    fn dispose(&mut self) {
        self.password = None;
    }
}

impl fmt::Debug for PlainClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlainClient")
            .field("completed", &self.completed)
            .field("authorization_id", &self.authorization_id.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Answers the name and password callbacks with fixed values.
    struct Fixed(Option<&'static str>, Option<&'static str>);

    impl CallbackHandler for Fixed {
        fn handle(&self, callbacks: &mut [Callback], _subject: Option<&Subject>) -> Result<(), Error> {
            for callback in callbacks {
                match callback {
                    Callback::Name(name) => name.set_name(self.0.map(str::to_owned)),
                    Callback::Password(password) => password.set_password(self.1.map(Password::new)),
                    _ => return Err(Error::kafka_message("unexpected")),
                }
            }
            Ok(())
        }
    }

    /// RFC 4616 section 2: `message = [authzid] UTF8NUL authcid UTF8NUL passwd`.
    #[test]
    fn test_response_is_rfc_4616_message() {
        let mut client = PlainClient::create(None, &Fixed(Some("tim"), Some("tanstaaftanstaaf")), None).unwrap();
        assert!(client.has_initial_response());
        assert!(!client.is_complete());
        let response = client.evaluate_challenge(&[]).unwrap().unwrap();
        assert_eq!(response, b"\0tim\0tanstaaftanstaaf");
        assert!(client.is_complete());

        // RFC 4616 section 4's second example: an authorization id, and UTF-8.
        let mut client = PlainClient::create(Some("Ursel"), &Fixed(Some("Kurt"), Some("xipj3plmq")), None).unwrap();
        assert_eq!(
            client.evaluate_challenge(b"ignored").unwrap().unwrap(),
            b"Ursel\0Kurt\0xipj3plmq"
        );
        let mut client = PlainClient::create(None, &Fixed(Some("\u{e9}"), Some("\u{2603}")), None).unwrap();
        assert_eq!(client.evaluate_challenge(&[]).unwrap().unwrap(), b"\0\xc3\xa9\0\xe2\x98\x83");
    }

    #[test]
    fn test_second_challenge_fails() {
        let mut client = PlainClient::create(None, &Fixed(Some("u"), Some("p")), None).unwrap();
        client.evaluate_challenge(&[]).unwrap();
        let error = client.evaluate_challenge(&[]).unwrap_err();
        assert!(error.is_local_illegal_state_error(), "{error:?}");
        assert_eq!(error.message(), "PLAIN authentication already completed");
    }

    #[test]
    fn test_missing_credentials() {
        for handler in [Fixed(None, Some("pc-made-up")), Fixed(Some("pc-user"), None)] {
            let error = PlainClient::create(None, &handler, None).unwrap_err();
            assert!(error.is_kafka_error(), "{error:?}");
            assert_eq!(error.message(), "PLAIN: authorization ID and password must be specified");
            assert!(std::error::Error::source(&error).is_none());
        }
    }

    #[test]
    fn test_handler_failure_is_the_cause() {
        struct Failing;
        impl CallbackHandler for Failing {
            fn handle(&self, _callbacks: &mut [Callback], _subject: Option<&Subject>) -> Result<(), Error> {
                Err(Error::kafka_message("no password here"))
            }
        }
        let error = PlainClient::create(None, &Failing, None).unwrap_err();
        assert_eq!(error.message(), "Cannot get userid/password");
        let cause = std::error::Error::source(&error).expect("the handler's error is the cause");
        assert_eq!(cause.to_string(), "no password here");
    }

    #[test]
    fn test_debug_hides_the_credentials() {
        let mut client = PlainClient::create(None, &Fixed(Some("pc-dbg-user"), Some("pc-dbg-made-up")), None).unwrap();
        for rendered in [format!("{client:?}"), {
            client.evaluate_challenge(&[]).unwrap();
            format!("{client:?}")
        }] {
            assert!(!rendered.contains("pc-dbg-user") && !rendered.contains("pc-dbg-made-up"));
        }
    }
}
