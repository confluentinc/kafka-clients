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

//! A stand-in for `javax.security.auth.login.LoginContext`.
//!
//! It is written from the JDK's documentation of `LoginContext` and
//! `LoginModule` and checked as a black box against JDK 17 for the results
//! and the messages it asserts; it follows no OpenJDK source. It covers the one
//! entry a client context has: `JaasContext` refuses a `sasl.jaas.config` with
//! any other number of login modules, and no static JAAS file is read, so the
//! JDK's combination of several modules by their control flags has no use
//! here. With one module the four control flags give the same results.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use crate::common::Error;
use crate::common::security::JaasConfig;

use super::AppConfigurationEntry;
use super::CallbackHandler;
use super::LoginModule;
use super::Subject;
use super::login_module::new_login_module;

/// The login of a subject through the login module of the one entry of a JAAS
/// configuration a client context has.
///
/// `login` initializes the module once, then runs its `login`, then its
/// `commit`, or its `abort` when either fails. A module is found by Java's
/// class name (`new_login_module`); an unknown name fails `login` with
/// "No LoginModule found for <name>", the name printed as
/// `AppConfigurationEntry::printable_login_module_name` gives it: `[hidden]`
/// for a name that is not written as a class name, which the JDK would print.
pub(crate) struct LoginContext {
    name: String,
    subject: Subject,
    callback_handler: Arc<dyn CallbackHandler>,
    entry: AppConfigurationEntry,
    module: Option<Box<dyn LoginModule>>,
    login_called: bool,
}

impl LoginContext {
    /// A context for the entry `name` of `config`, logging in `subject`, or a
    /// new subject when `None`.
    ///
    /// # Errors
    ///
    /// - `config` has no entry `name`: the JDK's `LoginException` "No
    ///   LoginModules configured for <name>", an `Error::is_kafka_error` error;
    /// - the entry has more than one login module, which no client context
    ///   has: an `Error::is_local_illegal_argument_error` error.
    pub(crate) fn new(
        name: &str,
        subject: Option<Subject>,
        callback_handler: Arc<dyn CallbackHandler>,
        config: &JaasConfig,
    ) -> Result<Self, Error> {
        let entry = match config.get_app_configuration_entry(name) {
            None | Some([]) => {
                return Err(Error::kafka_message(format!("No LoginModules configured for {name}")));
            },
            Some([entry]) => entry.clone(),
            Some(entries) => {
                return Err(Error::local_illegal_argument(format!(
                    "A client login context has one login module; the entry {name} has {}",
                    entries.len()
                )));
            },
        };
        Ok(Self {
            name: name.to_owned(),
            subject: subject.unwrap_or_default(),
            callback_handler,
            entry,
            module: None,
            login_called: false,
        })
    }

    /// Performs the authentication: the module's `login`, then its `commit`,
    /// or its `abort` if either failed.
    ///
    /// # Errors
    ///
    /// The authentication failed: the module's own error, "No LoginModule
    /// found for <name>" for an unknown module, or "Login Failure: all modules
    /// ignored" when the module asks to be ignored. The JDK's `LoginException`
    /// has no class in this crate, so each is an `Error::is_kafka_error` error
    /// unless the module's is another.
    pub(crate) fn login(&mut self) -> Result<(), Error> {
        self.login_called = true;
        let module = self.module()?;
        let result = match module.login() {
            Ok(true) => match module.commit() {
                Ok(true) => return Ok(()),
                Ok(false) => Err(Self::all_modules_ignored()),
                Err(error) => Err(error),
            },
            Ok(false) => Err(Self::all_modules_ignored()),
            Err(error) => Err(error),
        };
        // The abort's own failure is dropped: the login's is reported.
        let _ = module.abort();
        result
    }

    /// Logs the subject out, through the module's `logout`.
    ///
    /// # Errors
    ///
    /// `login` was never called: "null subject - logout called before login";
    /// the module is unknown: "No LoginModule found for <name>"; the
    /// module's `logout` asks to be ignored: "Login Failure: all modules
    /// ignored"; or the module's `logout` failed, with its error.
    #[cfg_attr(not(test), expect(dead_code, reason = "Kerberos' login logs out on re-login"))]
    pub(crate) fn logout(&mut self) -> Result<(), Error> {
        if !self.login_called {
            return Err(Error::kafka_message("null subject - logout called before login"));
        }
        if self.module()?.logout()? {
            Ok(())
        } else {
            Err(Self::all_modules_ignored())
        }
    }

    /// The authenticated subject.
    pub(crate) fn get_subject(&self) -> &Subject {
        &self.subject
    }

    /// The module, initialized on first use.
    fn module(&mut self) -> Result<&mut dyn LoginModule, Error> {
        if self.module.is_none() {
            let name = self.entry.get_login_module_name();
            let Some(mut module) = new_login_module(name) else {
                return Err(Error::kafka_message(format!(
                    "No LoginModule found for {}",
                    self.entry.printable_login_module_name()
                )));
            };
            module.initialize(
                &self.subject,
                Arc::clone(&self.callback_handler),
                &HashMap::new(),
                self.entry.get_options(),
            );
            self.module = Some(module);
        }
        Ok(self.module.as_deref_mut().expect("set above"))
    }

    fn all_modules_ignored() -> Error {
        Error::kafka_message("Login Failure: all modules ignored")
    }
}

impl fmt::Debug for LoginContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoginContext")
            .field("name", &self.name)
            .field("subject", &self.subject)
            .field("module", &self.entry.printable_login_module_name())
            .field("login_called", &self.login_called)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::common::config::types::Password;
    use crate::common::security::jdk::login_module::test_modules;
    use crate::common::security::plain::PlainLoginModule;

    struct NoCallbacks;

    impl CallbackHandler for NoCallbacks {
        fn handle(&self, _callbacks: &mut [super::super::Callback], _subject: Option<&Subject>) -> Result<(), Error> {
            Ok(())
        }
    }

    fn context_for(jaas: &str) -> LoginContext {
        let config = JaasConfig::new("KafkaClient", jaas).unwrap();
        LoginContext::new("KafkaClient", None, Arc::new(NoCallbacks), &config).unwrap()
    }

    const FLAGS: [&str; 4] = ["required", "requisite", "sufficient", "optional"];

    #[test]
    fn test_plain_login_fills_the_subject() {
        for flag in FLAGS {
            let mut context = context_for(&format!(
                "org.apache.kafka.common.security.plain.PlainLoginModule {flag} username=\"lc-user\" \
                 password=\"lc-made-up\";"
            ));
            context.login().unwrap();
            let subject = context.get_subject();
            assert_eq!(*subject.public_credentials::<String>()[0], "lc-user");
            assert_eq!(subject.private_credentials::<Password>()[0].value(), "lc-made-up");
            context.logout().unwrap();
        }
    }

    /// An unknown module fails the login with the JDK's message, and a logout
    /// after the failed login fails the same way, as the JDK's does.
    #[test]
    fn test_unknown_login_module() {
        for flag in FLAGS {
            let mut context = context_for(&format!("com.example.NoSuchModule {flag};"));
            let error = context.login().unwrap_err();
            assert!(error.is_kafka_error(), "{error:?}");
            assert_eq!(error.message(), "No LoginModule found for com.example.NoSuchModule");
            assert_eq!(
                context.logout().unwrap_err().message(),
                "No LoginModule found for com.example.NoSuchModule"
            );
        }
    }

    /// A module is named by Java's class name, exactly: the Rust module path
    /// of its translation is not a name of it, and fails as any unknown name
    /// does.
    #[test]
    fn test_only_the_java_class_name_is_a_login_module() {
        const RUST_PATH: &str = "common.security.plain.PlainLoginModule";
        assert_eq!(
            PlainLoginModule::NAME,
            "org.apache.kafka.common.security.plain.PlainLoginModule"
        );
        assert!(new_login_module(PlainLoginModule::NAME).is_some());
        assert!(new_login_module(RUST_PATH).is_none());
        for flag in FLAGS {
            let mut context = context_for(&format!("{RUST_PATH} {flag} username=\"lc-user\" password=\"lc-made-up\";"));
            let error = context.login().unwrap_err();
            assert!(error.is_kafka_error(), "{error:?}");
            assert_eq!(error.message(), format!("No LoginModule found for {RUST_PATH}"));
            assert_eq!(context.get_subject().public_credentials_count(), 0);
        }
    }

    /// A logout before any login is refused with the JDK's message.
    #[test]
    fn test_logout_before_login() {
        let mut context = context_for("org.apache.kafka.common.security.plain.PlainLoginModule required;");
        assert_eq!(
            context.logout().unwrap_err().message(),
            "null subject - logout called before login"
        );
    }

    /// A module failing in `login` or in `commit` fails the login with its own
    /// error, and is aborted.
    #[test]
    fn test_failing_module_is_aborted() {
        for flag in FLAGS {
            let aborts = test_modules::LOGIN_FAILING_ABORTS.load(Ordering::SeqCst);
            let mut context = context_for(&format!("{} {flag};", test_modules::LOGIN_FAILING));
            assert_eq!(context.login().unwrap_err().message(), "login failed here");
            assert_eq!(test_modules::LOGIN_FAILING_ABORTS.load(Ordering::SeqCst), aborts + 1);

            let aborts = test_modules::COMMIT_FAILING_ABORTS.load(Ordering::SeqCst);
            let mut context = context_for(&format!("{} {flag};", test_modules::COMMIT_FAILING));
            assert_eq!(context.login().unwrap_err().message(), "commit failed here");
            assert_eq!(test_modules::COMMIT_FAILING_ABORTS.load(Ordering::SeqCst), aborts + 1);
        }
    }

    /// A module that asks to be ignored fails the login, and the logout after
    /// it, with the JDK's message.
    #[test]
    fn test_ignoring_module() {
        for flag in FLAGS {
            let mut context = context_for(&format!("{} {flag};", test_modules::IGNORING));
            assert_eq!(context.login().unwrap_err().message(), "Login Failure: all modules ignored");
            assert_eq!(context.logout().unwrap_err().message(), "Login Failure: all modules ignored");
        }
    }

    /// A module whose `logout` asks to be ignored fails the logout after a
    /// successful login with the JDK's message.
    #[test]
    fn test_logout_ignored_after_login() {
        for flag in FLAGS {
            let mut context = context_for(&format!("{} {flag};", test_modules::LOGOUT_IGNORING));
            context.login().unwrap();
            assert_eq!(context.logout().unwrap_err().message(), "Login Failure: all modules ignored");
        }
    }

    #[test]
    fn test_unknown_entry_name() {
        let config = JaasConfig::new(
            "KafkaClient",
            "org.apache.kafka.common.security.plain.PlainLoginModule required;",
        )
        .unwrap();
        let error = LoginContext::new("Other", None, Arc::new(NoCallbacks), &config).unwrap_err();
        assert_eq!(error.message(), "No LoginModules configured for Other");
    }

    #[test]
    fn test_debug_hides_the_credentials() {
        let mut context = context_for(
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"lc-dbg-user\" \
             password=\"lc-dbg-made-up\";",
        );
        context.login().unwrap();
        let rendered = format!("{context:?}");
        assert!(!rendered.contains("lc-dbg-user") && !rendered.contains("lc-dbg-made-up"));
    }

    /// A quoted first token is the module's name whatever it holds. When it
    /// is not written as a class name, the login's and the logout's errors
    /// and the context's `Debug` print `[hidden]` in its place, where the JDK
    /// prints the token.
    #[test]
    fn test_unknown_login_module_not_written_as_a_class_name_is_hidden() {
        for flag in FLAGS {
            let mut context = context_for(&format!("\"username=lc-user lc-made-up-S3cr3t\" {flag};"));
            let error = context.login().unwrap_err();
            assert!(error.is_kafka_error(), "{error:?}");
            assert_eq!(error.message(), "No LoginModule found for [hidden]");
            assert_eq!(context.logout().unwrap_err().message(), "No LoginModule found for [hidden]");
            for rendered in [
                format!("{error:?}"),
                error.to_string(),
                format!("{context:?}"),
                format!("{context:#?}"),
            ] {
                assert!(
                    !rendered.contains("lc-user") && !rendered.contains("S3cr3t"),
                    "the module name leaked: {rendered}"
                );
            }
        }
    }
}
