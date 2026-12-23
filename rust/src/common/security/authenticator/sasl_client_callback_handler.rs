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

//! Translated from `org.apache.kafka.common.security.authenticator.SaslClientCallbackHandler`.

use std::collections::HashMap;

use crate::common::Error;
use crate::common::config::SaslConfigs;
use crate::common::config::types::Password;
use crate::common::security::auth::{AuthenticateCallbackHandler, SaslExtensions};
use crate::common::security::jdk::{AppConfigurationEntry, Callback, CallbackHandler, Subject, unsupported_callback};
use crate::common::security::scram::internals::ScramMechanism;

/// Default callback handler for SASL clients. The callbacks required for the
/// SASL mechanism configured for the client should be supported by this
/// callback handler. See the [Java SASL API](https://docs.oracle.com/javase/8/docs/technotes/guides/security/sasl/sasl-refguide.html)
/// for the list of SASL callback handlers required for each SASL mechanism.
///
/// For adding custom SASL extensions, a `SaslExtensions` may be added to the
/// subject's public credentials.
///
/// # Translation notes
///
/// Java reads the subject of the calling context (`Subject.current()`, which
/// the authenticator sets with `callAs`); Rust has none, so `handle` takes the
/// subject the authenticator runs as. The password is read from the subject's
/// private credentials as a `Password`, where `PlainLoginModule` puts it.
#[doc(alias = "org.apache.kafka.common.security.authenticator.SaslClientCallbackHandler")]
#[derive(Debug, Default)]
pub(crate) struct SaslClientCallbackHandler {
    mechanism: String,
}

impl AuthenticateCallbackHandler for SaslClientCallbackHandler {
    #[doc(alias = "org.apache.kafka.common.security.authenticator.SaslClientCallbackHandler#configure")]
    fn configure(
        &mut self,
        _configs: &SaslConfigs,
        sasl_mechanism: &str,
        _jaas_config_entries: &[AppConfigurationEntry],
    ) {
        self.mechanism = sasl_mechanism.to_owned();
    }

    #[doc(alias = "org.apache.kafka.common.security.authenticator.SaslClientCallbackHandler#close")]
    fn close(&self) {}
}

impl CallbackHandler for SaslClientCallbackHandler {
    #[doc(alias = "org.apache.kafka.common.security.authenticator.SaslClientCallbackHandler#handle")]
    fn handle(&self, callbacks: &mut [Callback], subject: Option<&Subject>) -> Result<(), Error> {
        for callback in callbacks {
            match callback {
                Callback::Name(nc) => {
                    let name =
                        match subject.and_then(|subject| subject.public_credentials::<String>().into_iter().next()) {
                            Some(name) => Some(name.as_str().to_owned()),
                            None => nc.get_default_name().map(str::to_owned),
                        };
                    nc.set_name(name);
                },
                Callback::Password(pc) => {
                    match subject.and_then(|subject| subject.private_credentials::<Password>().into_iter().next()) {
                        Some(password) => pc.set_password(Some(Password::clone(&password))),
                        None => {
                            return Err(unsupported_callback(
                                "Could not login: the client is being asked for a password, but the Kafka client \
                                 code does not currently support obtaining a password from the user.",
                            ));
                        },
                    }
                },
                Callback::Realm(rc) => {
                    let default_text = rc.get_default_text().map(str::to_owned);
                    rc.set_text(default_text);
                },
                Callback::Authorize(ac) => {
                    let authorized = ac.get_authentication_id() == ac.get_authorization_id();
                    ac.set_authorized(authorized);
                    if ac.is_authorized() {
                        let authz_id = ac.get_authorization_id().to_owned();
                        ac.set_authorized_id(&authz_id);
                    }
                },
                Callback::ScramExtensions(callback) => {
                    if ScramMechanism::is_scram(&self.mechanism)
                        && let Some(extensions) = subject.and_then(|subject| {
                            subject.public_credentials::<HashMap<String, String>>().into_iter().next()
                        })
                    {
                        callback.set_extensions(extensions);
                    }
                },
                Callback::SaslExtensions(callback) => {
                    if self.mechanism != SaslConfigs::GSSAPI_MECHANISM
                        && let Some(extensions) = subject
                            .and_then(|subject| subject.public_credentials::<SaslExtensions>().into_iter().next())
                    {
                        callback.set_extensions(extensions);
                    }
                },
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::common::security::auth::SaslExtensionsCallback;
    use crate::common::security::jdk::{AuthorizeCallback, NameCallback, PasswordCallback, RealmCallback};
    use crate::common::security::scram::ScramExtensionsCallback;

    fn handler(mechanism: &str) -> SaslClientCallbackHandler {
        let mut handler = SaslClientCallbackHandler::default();
        handler.configure(&SaslConfigs::default(), mechanism, &[]);
        handler
    }

    fn plain_subject() -> Subject {
        let subject = Subject::default();
        subject.add_public_credential("sccbh-user".to_string());
        subject.add_private_credential(Password::new("sccbh-made-up"));
        subject
    }

    #[test]
    fn test_name_and_password_come_from_the_subject() {
        let subject = plain_subject();
        let mut callbacks = [
            Callback::Name(NameCallback::new()),
            Callback::Password(PasswordCallback::new()),
        ];
        handler("PLAIN").handle(&mut callbacks, Some(&subject)).unwrap();
        let [Callback::Name(name), Callback::Password(password)] = &callbacks else {
            unreachable!()
        };
        assert_eq!(name.get_name(), Some("sccbh-user"));
        assert_eq!(password.get_password().map(Password::value), Some("sccbh-made-up"));
    }

    /// Without a username the name is the callback's default; without a
    /// password the handler refuses, as Java's does.
    #[test]
    fn test_missing_credentials() {
        let subject = Subject::default();
        let mut callbacks = [Callback::Name(NameCallback::with_default_name("dflt"))];
        handler("PLAIN").handle(&mut callbacks, Some(&subject)).unwrap();
        let [Callback::Name(name)] = &callbacks else {
            unreachable!()
        };
        assert_eq!(name.get_name(), Some("dflt"));

        for subject in [Some(&subject), None] {
            let error = handler("PLAIN")
                .handle(&mut [Callback::Password(PasswordCallback::new())], subject)
                .unwrap_err();
            assert!(error.is_kafka_error(), "{error:?}");
            assert_eq!(
                error.message(),
                "Could not login: the client is being asked for a password, but the Kafka client code does not \
                 currently support obtaining a password from the user."
            );
        }
    }

    #[test]
    fn test_realm_and_authorize() {
        let mut callbacks = [
            Callback::Realm(RealmCallback::with_default_text("R")),
            Callback::Realm(RealmCallback::new()),
            Callback::Authorize(AuthorizeCallback::new("a", "a")),
            Callback::Authorize(AuthorizeCallback::new("a", "b")),
        ];
        handler("PLAIN").handle(&mut callbacks, None).unwrap();
        let [
            Callback::Realm(realm),
            Callback::Realm(no_default),
            Callback::Authorize(same),
            Callback::Authorize(other),
        ] = &callbacks
        else {
            unreachable!()
        };
        assert_eq!(realm.get_text(), Some("R"));
        assert_eq!(no_default.get_text(), None);
        assert!(same.is_authorized());
        assert_eq!(same.get_authorized_id(), Some("a"));
        assert!(!other.is_authorized());
        assert_eq!(other.get_authorized_id(), None);
    }

    #[test]
    fn test_scram_extensions_only_for_scram() {
        let subject = Subject::default();
        subject.add_public_credential(HashMap::from([("k".to_string(), "v".to_string())]));
        for (mechanism, expected) in [("SCRAM-SHA-256", 1), ("PLAIN", 0)] {
            let mut callbacks = [Callback::ScramExtensions(ScramExtensionsCallback::default())];
            handler(mechanism).handle(&mut callbacks, Some(&subject)).unwrap();
            let [Callback::ScramExtensions(callback)] = &callbacks else {
                unreachable!()
            };
            assert_eq!(callback.extensions().len(), expected, "{mechanism}");
        }
    }

    #[test]
    fn test_sasl_extensions_except_for_gssapi() {
        let subject = Subject::default();
        subject.add_public_credential(SaslExtensions::new(&HashMap::from([("k".to_string(), "v".to_string())])));
        let stored = subject.public_credentials::<SaslExtensions>().remove(0);
        for (mechanism, expected) in [("OAUTHBEARER", true), ("GSSAPI", false)] {
            let mut callbacks = [Callback::SaslExtensions(SaslExtensionsCallback::default())];
            handler(mechanism).handle(&mut callbacks, Some(&subject)).unwrap();
            let [Callback::SaslExtensions(callback)] = &callbacks else {
                unreachable!()
            };
            assert_eq!(Arc::ptr_eq(callback.extensions(), &stored), expected, "{mechanism}");
        }
    }
}
