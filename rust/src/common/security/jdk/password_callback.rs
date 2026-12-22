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

//! A stand-in for `javax.security.auth.callback.PasswordCallback`.

use std::fmt;

use crate::common::config::types::Password;

/// Asks a callback handler for a password.
///
/// It stands in for `javax.security.auth.callback.PasswordCallback`, written
/// from the JDK's documentation. The password is a [`Password`], never a
/// `String`, and the `Debug` prints only whether one is set. The JDK's prompt
/// and echo flag are left out because nothing in this crate shows a prompt.
#[derive(Clone, Default)]
pub(crate) struct PasswordCallback {
    password: Option<Password>,
}

impl PasswordCallback {
    /// A callback with no password set.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Sets the password, `None` for none.
    pub(crate) fn set_password(&mut self, password: Option<Password>) {
        self.password = password;
    }

    /// The password the handler set, if any.
    pub(crate) fn get_password(&self) -> Option<&Password> {
        self.password.as_ref()
    }

    /// Clears the password.
    pub(crate) fn clear_password(&mut self) {
        self.password = None;
    }
}

impl fmt::Debug for PasswordCallback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PasswordCallback")
            .field("password_set", &self.password.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::security::jdk::Callback;

    /// Neither the callback nor the `Callback` holding it prints the password.
    #[test]
    fn test_debug_hides_the_password() {
        let mut callback = PasswordCallback::new();
        callback.set_password(Some(Password::new("pwcb-made-up")));
        let renderings = [
            format!("{callback:?}"),
            format!("{callback:#?}"),
            format!("{:?}", Callback::Password(callback.clone())),
            format!("{:#?}", Callback::Password(callback)),
        ];
        for rendering in renderings {
            assert!(!rendering.contains("pwcb-made-up"), "a password was printed");
            assert!(rendering.contains("password_set: true"), "{rendering}");
        }
    }
}
