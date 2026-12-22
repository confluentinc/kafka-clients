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

//! A stand-in for `javax.security.auth.spi.LoginModule`, and the lookup of a
//! login module by its Java class name.

use std::collections::HashMap;
use std::sync::Arc;

use crate::common::Error;
use crate::common::security::plain::PlainLoginModule;

use super::CallbackHandler;
use super::Subject;

/// A login module: it authenticates a subject in two phases, `login` then
/// `commit`, or `abort`.
///
/// It stands in for `javax.security.auth.spi.LoginModule`, written from the
/// JDK's documentation. A method returning `Ok(false)` asks the login context
/// to ignore the module, as Java's `false` does.
pub(crate) trait LoginModule: Send + Sync {
    /// Initializes this module for `subject`, with its JAAS `options`.
    ///
    /// # Arguments
    ///
    /// - `subject` - the subject to authenticate
    /// - `callback_handler` - the handler to ask for credentials
    /// - `shared_state` - state shared with the other modules of the context
    /// - `options` - the module's options from the JAAS configuration
    fn initialize(
        &mut self,
        subject: &Subject,
        callback_handler: Arc<dyn CallbackHandler>,
        shared_state: &HashMap<String, String>,
        options: &HashMap<String, String>,
    );

    /// The first phase: authenticates the subject.
    ///
    /// # Errors
    ///
    /// The authentication failed: the JDK's `LoginException`.
    fn login(&mut self) -> Result<bool, Error>;

    /// The second phase, after every module's `login` succeeded.
    ///
    /// # Errors
    ///
    /// The commit failed: the JDK's `LoginException`.
    fn commit(&mut self) -> Result<bool, Error>;

    /// The second phase, after a module's `login` failed.
    ///
    /// # Errors
    ///
    /// The abort failed: the JDK's `LoginException`.
    fn abort(&mut self) -> Result<bool, Error>;

    /// Logs the subject out.
    ///
    /// # Errors
    ///
    /// The logout failed: the JDK's `LoginException`.
    fn logout(&mut self) -> Result<bool, Error>;
}

/// The login module `name`, as the JDK's `LoginContext` loads a class by
/// reflection, or `None` when this crate has no such module. A module is
/// named by Java's class name, exactly
/// (`org.apache.kafka.common.security.plain.PlainLoginModule`), so that a
/// `sasl.jaas.config` written for Java's clients works unchanged; no other
/// spelling of it, such as its Rust module path, finds one. A module a later
/// mechanism needs is added here.
pub(crate) fn new_login_module(name: &str) -> Option<Box<dyn LoginModule>> {
    match name {
        PlainLoginModule::NAME => Some(Box::new(PlainLoginModule)),
        #[cfg(test)]
        name => test_modules::new(name),
        #[cfg(not(test))]
        _ => None,
    }
}

/// Login modules for the login context's tests: one that fails in `login`,
/// one that fails in `commit`, one that asks to be ignored in every phase, and
/// one that logs in and asks to be ignored only in `logout`.
#[cfg(test)]
pub(crate) mod test_modules {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    pub(crate) const LOGIN_FAILING: &str = "org.example.LcLoginFailingModule";
    pub(crate) const COMMIT_FAILING: &str = "org.example.LcCommitFailingModule";
    pub(crate) const IGNORING: &str = "org.example.LcIgnoringModule";
    pub(crate) const LOGOUT_IGNORING: &str = "org.example.LcLogoutIgnoringModule";
    pub(crate) static LOGIN_FAILING_ABORTS: AtomicUsize = AtomicUsize::new(0);
    pub(crate) static COMMIT_FAILING_ABORTS: AtomicUsize = AtomicUsize::new(0);

    pub(crate) fn new(name: &str) -> Option<Box<dyn LoginModule>> {
        let module = match name {
            LOGIN_FAILING => TestModule::LoginFailing,
            COMMIT_FAILING => TestModule::CommitFailing,
            IGNORING => TestModule::Ignoring,
            LOGOUT_IGNORING => TestModule::LogoutIgnoring,
            _ => return None,
        };
        Some(Box::new(module))
    }

    enum TestModule {
        LoginFailing,
        CommitFailing,
        Ignoring,
        LogoutIgnoring,
    }

    impl LoginModule for TestModule {
        fn initialize(
            &mut self,
            _subject: &Subject,
            _callback_handler: Arc<dyn CallbackHandler>,
            _shared_state: &HashMap<String, String>,
            _options: &HashMap<String, String>,
        ) {
        }

        fn login(&mut self) -> Result<bool, Error> {
            match self {
                TestModule::LoginFailing => Err(Error::kafka_message("login failed here")),
                TestModule::CommitFailing | TestModule::LogoutIgnoring => Ok(true),
                TestModule::Ignoring => Ok(false),
            }
        }

        fn commit(&mut self) -> Result<bool, Error> {
            match self {
                TestModule::CommitFailing => Err(Error::kafka_message("commit failed here")),
                TestModule::LogoutIgnoring => Ok(true),
                TestModule::LoginFailing | TestModule::Ignoring => Ok(false),
            }
        }

        fn abort(&mut self) -> Result<bool, Error> {
            match self {
                TestModule::LoginFailing => {
                    LOGIN_FAILING_ABORTS.fetch_add(1, Ordering::SeqCst);
                    Ok(true)
                },
                TestModule::CommitFailing => {
                    COMMIT_FAILING_ABORTS.fetch_add(1, Ordering::SeqCst);
                    Ok(true)
                },
                TestModule::Ignoring => Ok(false),
                TestModule::LogoutIgnoring => Ok(true),
            }
        }

        fn logout(&mut self) -> Result<bool, Error> {
            match self {
                TestModule::Ignoring | TestModule::LogoutIgnoring => Ok(false),
                TestModule::LoginFailing | TestModule::CommitFailing => Ok(true),
            }
        }
    }
}
