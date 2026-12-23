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

//! A stand-in for `javax.security.auth.Subject`.

use std::any::Any;
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};

/// The principals and credentials of a login, shared by the login and the
/// authenticators of every connection that uses it.
///
/// It stands in for `javax.security.auth.Subject`, which Kafka's login modules
/// fill and its callback handlers read, and which neither the Rust standard
/// library nor the crate's dependencies have. It is written from the JDK's
/// documentation and holds what Kafka reads: the principals' names, and the
/// public and private credentials, each looked up by its type as Java's
/// `getPublicCredentials(Class)` does.
///
/// A clone is the same subject, as Java shares the object: a login that
/// refreshes its credentials writes them where every authenticator reads them.
/// Each credential set keeps insertion order and, as the JDK's sets, holds no
/// two equal credentials.
///
/// Its `Debug` prints the number of principals and of each credential set,
/// never a credential, as a private credential is a secret.
#[derive(Clone, Default)]
pub(crate) struct Subject {
    inner: Arc<RwLock<SubjectState>>,
}

#[derive(Default)]
struct SubjectState {
    principals: Vec<String>,
    public_credentials: Vec<Credential>,
    private_credentials: Vec<Credential>,
}

/// One credential, of any type.
struct Credential {
    value: Arc<dyn Any + Send + Sync>,
}

impl Subject {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, SubjectState> {
        self.inner.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, SubjectState> {
        self.inner.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds a principal, by name, unless the subject has it already. Returns
    /// whether it was added.
    #[cfg_attr(not(test), expect(dead_code, reason = "Kerberos' login adds the principal"))]
    pub(crate) fn add_principal(&self, name: &str) -> bool {
        let mut state = self.write();
        if state.principals.iter().any(|principal| principal == name) {
            return false;
        }
        state.principals.push(name.to_owned());
        true
    }

    /// The names of the principals, in the order they were added.
    #[cfg_attr(not(test), expect(dead_code, reason = "Kerberos reads the first principal"))]
    pub(crate) fn principals(&self) -> Vec<String> {
        self.read().principals.clone()
    }

    /// Adds a public credential unless an equal one of the same type is there.
    /// Returns whether it was added.
    pub(crate) fn add_public_credential<T>(&self, credential: T) -> bool
    where
        T: Any + Send + Sync + PartialEq,
    {
        add_credential(&mut self.write().public_credentials, credential)
    }

    /// Adds a private credential unless an equal one of the same type is there.
    /// Returns whether it was added.
    pub(crate) fn add_private_credential<T>(&self, credential: T) -> bool
    where
        T: Any + Send + Sync + PartialEq,
    {
        add_credential(&mut self.write().private_credentials, credential)
    }

    /// Removes the private credential equal to `credential`, as a login that
    /// refreshes its credentials does. Returns whether it was there.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the refreshing logins replace their credentials")
    )]
    pub(crate) fn remove_private_credential<T>(&self, credential: &T) -> bool
    where
        T: Any + Send + Sync + PartialEq,
    {
        let mut state = self.write();
        let before = state.private_credentials.len();
        state
            .private_credentials
            .retain(|existing| existing.value.downcast_ref::<T>() != Some(credential));
        state.private_credentials.len() != before
    }

    /// The public credentials of type `T`, in the order they were added.
    pub(crate) fn public_credentials<T: Any + Send + Sync>(&self) -> Vec<Arc<T>> {
        credentials_of(&self.read().public_credentials)
    }

    /// The private credentials of type `T`, in the order they were added.
    pub(crate) fn private_credentials<T: Any + Send + Sync>(&self) -> Vec<Arc<T>> {
        credentials_of(&self.read().private_credentials)
    }

    /// The number of public credentials, of every type.
    pub(crate) fn public_credentials_count(&self) -> usize {
        self.read().public_credentials.len()
    }

    /// Whether `self` and `other` are the same subject: Java's `==`.
    #[cfg(test)]
    pub(crate) fn same(&self, other: &Subject) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

fn add_credential<T>(credentials: &mut Vec<Credential>, credential: T) -> bool
where
    T: Any + Send + Sync + PartialEq,
{
    if credentials
        .iter()
        .any(|existing| existing.value.downcast_ref::<T>() == Some(&credential))
    {
        return false;
    }
    credentials.push(Credential { value: Arc::new(credential) });
    true
}

fn credentials_of<T: Any + Send + Sync>(credentials: &[Credential]) -> Vec<Arc<T>> {
    credentials
        .iter()
        .filter_map(|credential| Arc::clone(&credential.value).downcast::<T>().ok())
        .collect()
}

impl fmt::Debug for Subject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.read();
        f.debug_struct("Subject")
            .field("principals", &state.principals.len())
            .field("public_credentials", &state.public_credentials.len())
            .field("private_credentials", &state.private_credentials.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::config::types::Password;

    #[test]
    fn test_credentials_are_looked_up_by_type_in_insertion_order() {
        let subject = Subject::default();
        assert!(subject.add_public_credential("first".to_string()));
        assert!(subject.add_public_credential("second".to_string()));
        assert!(
            !subject.add_public_credential("first".to_string()),
            "a set holds no two equal credentials"
        );
        assert!(subject.add_private_credential(Password::new("made-up-pw")));
        let names: Vec<String> = subject.public_credentials::<String>().iter().map(|s| s.to_string()).collect();
        assert_eq!(names, ["first", "second"]);
        assert!(subject.private_credentials::<String>().is_empty());
        assert_eq!(subject.private_credentials::<Password>().len(), 1);
        assert_eq!(subject.public_credentials_count(), 2);
        assert!(subject.remove_private_credential(&Password::new("made-up-pw")));
        assert!(!subject.remove_private_credential(&Password::new("made-up-pw")));
        assert!(subject.private_credentials::<Password>().is_empty());
    }

    #[test]
    fn test_a_clone_is_the_same_subject() {
        let subject = Subject::default();
        let shared = subject.clone();
        shared.add_public_credential("user".to_string());
        assert_eq!(subject.public_credentials::<String>().len(), 1);
        assert!(subject.same(&shared));
        assert!(!subject.same(&Subject::default()));
    }

    #[test]
    fn test_principals() {
        let subject = Subject::default();
        assert!(subject.add_principal("kafka/host@REALM"));
        assert!(!subject.add_principal("kafka/host@REALM"));
        assert_eq!(subject.principals(), ["kafka/host@REALM"]);
    }

    #[test]
    fn test_debug_prints_counts_only() {
        let subject = Subject::default();
        subject.add_public_credential("made-up-user".to_string());
        subject.add_private_credential(Password::new("made-up-pw"));
        subject.add_private_credential("made-up-raw".to_string());
        let rendered = format!("{subject:?}");
        assert_eq!(
            rendered,
            "Subject { principals: 0, public_credentials: 1, private_credentials: 2 }"
        );
        for secret in ["made-up-user", "made-up-pw", "made-up-raw"] {
            assert!(!rendered.contains(secret), "the subject's Debug printed a credential");
        }
    }
}
