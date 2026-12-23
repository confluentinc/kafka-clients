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

//! A stand-in for `javax.security.auth.login.AppConfigurationEntry`.

use std::collections::HashMap;
use std::fmt;

use crate::common::Error;
use crate::common::config::types::Password;

/// One login module of a JAAS login configuration: the module's class name,
/// its control flag and its options.
///
/// It stands in for `javax.security.auth.login.AppConfigurationEntry`, which
/// Kafka's `JaasConfig` builds and `JaasContext` hands to the login code, and
/// which neither the Rust standard library nor the crate's dependencies have.
/// It is written from the JDK's documentation and holds what Kafka reads. The
/// options are strings, the only values `JaasConfig` puts in them.
///
/// Its `Debug` prints the number of options, never their names or values: the
/// values hold the credentials, and a password written unquoted with a space
/// and an `=` in it parses as two options, so part of it can land in a name.
/// It prints the module's name as [`Self::printable_login_module_name`] gives
/// it.
#[derive(Clone)]
pub(crate) struct AppConfigurationEntry {
    login_module_name: String,
    control_flag: LoginModuleControlFlag,
    options: HashMap<String, String>,
}

impl AppConfigurationEntry {
    /// An entry for the login module `login_module_name`.
    ///
    /// # Arguments
    ///
    /// - `login_module_name` - the fully qualified class name of the login
    ///   module
    /// - `control_flag` - the module's control flag
    /// - `options` - the module's options
    ///
    /// # Errors
    ///
    /// `Error::is_local_illegal_argument_error` if `login_module_name` is
    /// empty, with no message, as the JDK's constructor throws an
    /// `IllegalArgumentException` without one.
    pub(crate) fn new(
        login_module_name: String,
        control_flag: LoginModuleControlFlag,
        options: HashMap<String, String>,
    ) -> Result<Self, Error> {
        if login_module_name.is_empty() {
            return Err(Error::local_illegal_argument(""));
        }
        Ok(AppConfigurationEntry { login_module_name, control_flag, options })
    }

    /// Returns the fully qualified class name of the login module.
    pub(crate) fn get_login_module_name(&self) -> &str {
        &self.login_module_name
    }

    /// Returns the module's name as an error message or a `Debug` may print
    /// it: the name itself when it is written as a class name (letters,
    /// digits, `.`, `_` and `$`), and `[hidden]` otherwise.
    ///
    /// The JDK has no such method: it prints the name as it is. A quoted first
    /// token of `sasl.jaas.config` is the module's name whatever it holds, so
    /// a value that quotes the credentials there would put them in "No
    /// LoginModule found for …". A name written as a class name, known or
    /// not, is printed as the JDK prints it. `[hidden]` is the text
    /// `JaasConfig`'s messages print for a token, `Password.toString()`'s.
    pub(crate) fn printable_login_module_name(&self) -> &str {
        let written_as_a_class_name = self
            .login_module_name
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '.' | '_' | '$'));
        if written_as_a_class_name {
            &self.login_module_name
        } else {
            Password::HIDDEN
        }
    }

    /// Returns the module's control flag.
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) fn get_control_flag(&self) -> LoginModuleControlFlag {
        self.control_flag
    }

    /// Returns the module's options.
    pub(crate) fn get_options(&self) -> &HashMap<String, String> {
        &self.options
    }
}

impl fmt::Debug for AppConfigurationEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppConfigurationEntry")
            .field("login_module_name", &self.printable_login_module_name())
            .field("control_flag", &self.control_flag)
            .field("options", &self.options.len())
            .finish()
    }
}

/// Whether a login module must succeed for the login to succeed, and whether
/// the next modules run: Java's
/// `javax.security.auth.login.AppConfigurationEntry.LoginModuleControlFlag`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LoginModuleControlFlag {
    /// The module must succeed; the next modules run either way.
    Required,
    /// The module must succeed; if it fails, no other module runs.
    Requisite,
    /// The module need not succeed; if it succeeds, no other module runs.
    Sufficient,
    /// The module need not succeed.
    Optional,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_empty_login_module_name_is_refused_without_a_message() {
        let error = AppConfigurationEntry::new(String::new(), LoginModuleControlFlag::Required, HashMap::new())
            .expect_err("an empty name is refused");
        assert!(error.is_local_illegal_argument_error(), "{error:?}");
        assert_eq!(error.message(), "");
    }

    #[test]
    fn test_accessors() {
        let options = HashMap::from([("k".to_owned(), "v".to_owned())]);
        let entry =
            AppConfigurationEntry::new("a.B".to_owned(), LoginModuleControlFlag::Optional, options.clone()).unwrap();
        assert_eq!(entry.get_login_module_name(), "a.B");
        assert_eq!(entry.get_control_flag(), LoginModuleControlFlag::Optional);
        assert_eq!(entry.get_options(), &options);
    }

    #[test]
    fn test_debug_prints_the_option_count_only() {
        // `password=ab cd=ef` parses as `password=ab` and `cd=ef`: the second
        // half of the password is an option name.
        let options = HashMap::from([
            ("username".to_owned(), "made-up-user".to_owned()),
            ("password".to_owned(), "made-up-S3cr3t".to_owned()),
            ("madeuphalf".to_owned(), "ef".to_owned()),
        ]);
        let entry = AppConfigurationEntry::new("a.B".to_owned(), LoginModuleControlFlag::Required, options).unwrap();
        for rendered in [format!("{entry:?}"), format!("{entry:#?}")] {
            assert!(!rendered.contains("made-up"), "an option value leaked");
            assert!(!rendered.contains("madeuphalf"), "an option name leaked");
            assert!(!rendered.contains("password"), "an option name leaked");
            assert!(rendered.contains("Required"));
        }
        assert_eq!(
            format!("{entry:?}"),
            "AppConfigurationEntry { login_module_name: \"a.B\", control_flag: Required, options: 3 }"
        );
    }

    /// A name written as a class name is printed, known or not; any other
    /// text, which only a quoted first token of `sasl.jaas.config` can be, is
    /// not, in the printable name and in `Debug`.
    #[test]
    fn test_printable_login_module_name() {
        let entry_named = |name: &str| {
            AppConfigurationEntry::new(name.to_owned(), LoginModuleControlFlag::Required, HashMap::new()).unwrap()
        };
        for name in [
            "org.apache.kafka.common.security.plain.PlainLoginModule",
            "com.example.NoSuchModule",
            "PlainLoginModule",
            "a.B$C_1",
            "é.Ünïcode",
        ] {
            assert_eq!(entry_named(name).printable_login_module_name(), name);
        }
        for name in [
            "username=u made-up-S3cr3t",
            "made-up-S3cr3t",
            "made up",
            "a/b",
            "a\"b",
            " a.B",
        ] {
            let entry = entry_named(name);
            assert_eq!(entry.printable_login_module_name(), "[hidden]", "{name:?}");
            assert_eq!(entry.get_login_module_name(), name);
            for rendered in [format!("{entry:?}"), format!("{entry:#?}")] {
                assert!(!rendered.contains(name), "the name leaked: {rendered}");
                assert!(rendered.contains("[hidden]"), "{rendered}");
            }
        }
    }
}
