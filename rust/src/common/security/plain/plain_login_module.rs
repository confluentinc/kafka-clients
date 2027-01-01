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

//! Translated from `org.apache.kafka.common.security.plain.PlainLoginModule`.

use std::collections::HashMap;
use std::sync::Arc;

use crate::common::Error;
use crate::common::config::types::Password;
use crate::common::security::jdk::{CallbackHandler, LoginModule, Subject};

/// The login module of SASL/PLAIN: it puts the `username` option into the
/// subject's public credentials and the `password` option into its private
/// credentials.
///
/// # Translation notes
///
/// Java's static block registers the broker's `PlainSaslServer` provider, which
/// is not translated. The password goes into the subject as a [`Password`],
/// never a `String`.
#[doc(alias = "org.apache.kafka.common.security.plain.PlainLoginModule")]
#[derive(Debug, Default)]
pub(crate) struct PlainLoginModule;

impl PlainLoginModule {
    /// The name by which `sasl.jaas.config` names the module: Java's class
    /// name, exactly. This crate has no such package; the name is kept so that
    /// a configuration written for Java's clients works here unchanged.
    pub(crate) const NAME: &str = "org.apache.kafka.common.security.plain.PlainLoginModule";

    const USERNAME_CONFIG: &str = "username";
    const PASSWORD_CONFIG: &str = "password";
}

impl LoginModule for PlainLoginModule {
    #[doc(alias = "org.apache.kafka.common.security.plain.PlainLoginModule#initialize")]
    fn initialize(
        &mut self,
        subject: &Subject,
        _callback_handler: Arc<dyn CallbackHandler>,
        _shared_state: &HashMap<String, String>,
        options: &HashMap<String, String>,
    ) {
        if let Some(username) = options.get(Self::USERNAME_CONFIG) {
            subject.add_public_credential(username.clone());
        }
        if let Some(password) = options.get(Self::PASSWORD_CONFIG) {
            subject.add_private_credential(Password::new(password.as_str()));
        }
    }

    #[doc(alias = "org.apache.kafka.common.security.plain.PlainLoginModule#login")]
    fn login(&mut self) -> Result<bool, Error> {
        Ok(true)
    }

    #[doc(alias = "org.apache.kafka.common.security.plain.PlainLoginModule#commit")]
    fn commit(&mut self) -> Result<bool, Error> {
        Ok(true)
    }

    #[doc(alias = "org.apache.kafka.common.security.plain.PlainLoginModule#abort")]
    fn abort(&mut self) -> Result<bool, Error> {
        Ok(false)
    }

    #[doc(alias = "org.apache.kafka.common.security.plain.PlainLoginModule#logout")]
    fn logout(&mut self) -> Result<bool, Error> {
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::security::jdk::Callback;

    struct NoCallbacks;

    impl CallbackHandler for NoCallbacks {
        fn handle(&self, _callbacks: &mut [Callback], _subject: Option<&Subject>) -> Result<(), Error> {
            Ok(())
        }
    }

    fn initialize(options: &[(&str, &str)]) -> Subject {
        let subject = Subject::default();
        let options = options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        PlainLoginModule.initialize(&subject, Arc::new(NoCallbacks), &HashMap::new(), &options);
        subject
    }

    #[test]
    fn test_initialize_puts_the_options_into_the_subject() {
        let subject = initialize(&[("username", "plm-user"), ("password", "plm-made-up"), ("other", "x")]);
        let names: Vec<String> = subject.public_credentials::<String>().iter().map(|s| s.to_string()).collect();
        assert_eq!(names, ["plm-user"]);
        assert!(
            subject.private_credentials::<String>().is_empty(),
            "the password is never a String"
        );
        assert_eq!(subject.private_credentials::<Password>()[0].value(), "plm-made-up");
    }

    #[test]
    fn test_missing_options_add_nothing() {
        let subject = initialize(&[]);
        assert!(subject.public_credentials::<String>().is_empty());
        assert!(subject.private_credentials::<Password>().is_empty());
    }

    #[test]
    fn test_phases() {
        let mut module = PlainLoginModule;
        assert!(module.login().unwrap());
        assert!(module.commit().unwrap());
        assert!(!module.abort().unwrap());
        assert!(module.logout().unwrap());
    }
}
