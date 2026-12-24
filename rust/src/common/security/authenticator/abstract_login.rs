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

//! Translated from `org.apache.kafka.common.security.authenticator.AbstractLogin`.

use std::fmt;
use std::sync::Arc;

use log::info;

use crate::common::Error;
use crate::common::config::SaslConfigs;
use crate::common::security::JaasConfig;
use crate::common::security::auth::AuthenticateCallbackHandler;
use crate::common::security::jdk::{
    AppConfigurationEntry, Callback, CallbackHandler, LoginContext, Subject, unsupported_callback,
};

/// Base login class that implements methods common to typical SASL mechanisms.
///
/// # Translation notes
///
/// Java's abstract class becomes a struct that each login holds and forwards
/// `Login`'s shared methods to; a login supplies `service_name` and `close`.
#[doc(alias = "org.apache.kafka.common.security.authenticator.AbstractLogin")]
#[derive(Default)]
pub(crate) struct AbstractLogin {
    context_name: String,
    configuration: Option<JaasConfig>,
    login_context: Option<LoginContext>,
    login_callback_handler: Option<Arc<dyn AuthenticateCallbackHandler>>,
}

impl AbstractLogin {
    #[doc(alias = "org.apache.kafka.common.security.authenticator.AbstractLogin#configure")]
    pub(crate) fn configure(
        &mut self,
        _configs: &SaslConfigs,
        context_name: &str,
        configuration: &JaasConfig,
        login_callback_handler: Arc<dyn AuthenticateCallbackHandler>,
    ) {
        self.context_name = context_name.to_owned();
        self.configuration = Some(configuration.clone());
        self.login_callback_handler = Some(login_callback_handler);
    }

    /// # Errors
    ///
    /// The login context cannot be created, or its login fails: the JDK's
    /// `LoginException`, an `Error::is_kafka_error` error.
    #[doc(alias = "org.apache.kafka.common.security.authenticator.AbstractLogin#login")]
    pub(crate) fn login(&mut self) -> Result<&LoginContext, Error> {
        let (Some(configuration), Some(handler)) = (&self.configuration, &self.login_callback_handler) else {
            return Err(Error::local_illegal_state("The login is not configured"));
        };
        let handler: Arc<dyn CallbackHandler> = Arc::clone(handler) as Arc<dyn AuthenticateCallbackHandler>;
        let mut login_context = LoginContext::new(&self.context_name, None, handler, configuration)?;
        login_context.login()?;
        info!("Successfully logged in.");
        Ok(self.login_context.insert(login_context))
    }

    /// The subject of the login context. Java dereferences a login context
    /// that is null before `login`; here an empty subject is returned then.
    #[doc(alias = "org.apache.kafka.common.security.authenticator.AbstractLogin#subject")]
    pub(crate) fn subject(&self) -> Subject {
        self.login_context
            .as_ref()
            .map(|context| context.get_subject().clone())
            .unwrap_or_default()
    }

    #[doc(alias = "org.apache.kafka.common.security.authenticator.AbstractLogin#contextName")]
    #[cfg_attr(not(test), expect(dead_code, reason = "Kerberos' login re-logs in with it"))]
    pub(crate) fn context_name(&self) -> &str {
        &self.context_name
    }

    #[doc(alias = "org.apache.kafka.common.security.authenticator.AbstractLogin#configuration")]
    #[cfg_attr(not(test), expect(dead_code, reason = "Kerberos' login re-logs in with it"))]
    pub(crate) fn configuration(&self) -> Option<&JaasConfig> {
        self.configuration.as_ref()
    }
}

impl fmt::Debug for AbstractLogin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AbstractLogin")
            .field("context_name", &self.context_name)
            .field("login_context", &self.login_context)
            .finish_non_exhaustive()
    }
}

/// Callback handler for creating login context. Login callback handlers should
/// support the callbacks required for the login modules used by the
/// KafkaServer and KafkaClient contexts. Kafka does not support callback
/// handlers which require additional user input.
#[doc(alias = "org.apache.kafka.common.security.authenticator.AbstractLogin$DefaultLoginCallbackHandler")]
#[derive(Debug, Default)]
pub(crate) struct DefaultLoginCallbackHandler;

impl AuthenticateCallbackHandler for DefaultLoginCallbackHandler {
    fn configure(
        &mut self,
        _configs: &SaslConfigs,
        _sasl_mechanism: &str,
        _jaas_config_entries: &[AppConfigurationEntry],
    ) {
    }

    fn close(&self) {}
}

impl CallbackHandler for DefaultLoginCallbackHandler {
    fn handle(&self, callbacks: &mut [Callback], _subject: Option<&Subject>) -> Result<(), Error> {
        for callback in callbacks {
            match callback {
                Callback::Name(nc) => {
                    let default_name = nc.get_default_name().map(str::to_owned);
                    nc.set_name(default_name);
                },
                Callback::Password(_) => {
                    return Err(unsupported_callback(
                        "Could not login: the client is being asked for a password, but the Kafka client code \
                         does not currently support obtaining a password from the user.",
                    ));
                },
                Callback::Realm(rc) => {
                    let default_text = rc.get_default_text().map(str::to_owned);
                    rc.set_text(default_text);
                },
                _ => return Err(unsupported_callback("Unrecognized SASL Login callback")),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::security::jdk::{NameCallback, PasswordCallback, RealmCallback};

    #[test]
    fn test_default_login_callback_handler() {
        let handler = DefaultLoginCallbackHandler;
        let mut callbacks = [
            Callback::Name(NameCallback::with_default_name("dflt")),
            Callback::Realm(RealmCallback::with_default_text("R")),
        ];
        handler.handle(&mut callbacks, None).unwrap();
        let [Callback::Name(name), Callback::Realm(realm)] = &callbacks else {
            unreachable!()
        };
        assert_eq!(name.get_name(), Some("dflt"));
        assert_eq!(realm.get_text(), Some("R"));

        let error = handler
            .handle(&mut [Callback::Password(PasswordCallback::new())], None)
            .unwrap_err();
        assert!(error.is_kafka_error(), "{error:?}");
        assert_eq!(
            error.message(),
            "Could not login: the client is being asked for a password, but the Kafka client code does not \
             currently support obtaining a password from the user."
        );
        let error = handler
            .handle(&mut [Callback::ScramExtensions(Default::default())], None)
            .unwrap_err();
        assert_eq!(error.message(), "Unrecognized SASL Login callback");
    }
}
