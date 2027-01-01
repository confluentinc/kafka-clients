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

//! Translated from `org.apache.kafka.common.security.auth.SaslExtensions`.

use std::collections::HashMap;
use std::fmt;

/// A simple immutable value object class holding customizable SASL extensions.
///
/// **Note on object identity and equality**: `SaslExtensions` *intentionally*
/// compares by identity, not by the values of its extensions map.
///
/// The reason for this approach to equality is based off of the manner in
/// which credentials are stored in a subject. `SaslExtensions` are added to and
/// removed from a subject via its public credentials, which are stored in a
/// set, so object equality becomes a concern. With shallow, reference-based
/// equality, distinct `SaslExtensions` instances with the same map values can
/// be considered unique. This is critical to operations like token refresh.
///
/// See KAFKA-14062 for more detail.
///
/// # Translation notes
///
/// Java's class is `@InterfaceAudience.Public`; it stays crate-private until
/// the public login and callback surface is designed.
#[doc(alias = "org.apache.kafka.common.security.auth.SaslExtensions")]
pub(crate) struct SaslExtensions {
    extensions_map: HashMap<String, String>,
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "only the OAUTHBEARER login puts a `SaslExtensions` in the subject"
    )
)]
impl SaslExtensions {
    #[doc(alias = "org.apache.kafka.common.security.auth.SaslExtensions#SaslExtensions")]
    pub(crate) fn new(extensions_map: &HashMap<String, String>) -> Self {
        Self { extensions_map: extensions_map.clone() }
    }

    /// Returns an **immutable** map of the extension names and their values.
    #[doc(alias = "org.apache.kafka.common.security.auth.SaslExtensions#map")]
    pub(crate) fn map(&self) -> &HashMap<String, String> {
        &self.extensions_map
    }

    /// Creates an "empty" instance indicating no SASL extensions. *Do not cache
    /// the result of this method call* for use by multiple subjects as the
    /// references need to be unique.
    #[doc(alias = "org.apache.kafka.common.security.auth.SaslExtensions#empty")]
    pub(crate) fn empty() -> Self {
        Self { extensions_map: HashMap::new() }
    }
}

impl PartialEq for SaslExtensions {
    /// Implements equals using the reference comparison, as Java's
    /// `Object.equals`.
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for SaslExtensions {}

impl std::hash::Hash for SaslExtensions {
    /// Hashes the reference, as Java's `Object.hashCode`.
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(self, state);
    }
}

impl fmt::Display for SaslExtensions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SaslExtensions[extensionsMap={{")?;
        let mut entries: Vec<_> = self.extensions_map.iter().collect();
        entries.sort();
        for (index, (key, value)) in entries.into_iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{key}={value}")?;
        }
        write!(f, "}}]")
    }
}

impl fmt::Debug for SaslExtensions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // `SaslExtensionsTest#testReturnedMapIsImmutable` has no Rust test: `map()`
    // returns a shared reference, so the type gives out no map a caller could
    // change, and a write to it does not compile.

    // `SaslExtensionsTest#testCannotAddValueToMapReferenceAndGetFromExtensions`:
    // a change to the map the extensions were built from does not reach them.
    #[test]
    fn test_cannot_add_value_to_map_reference_and_get_from_extensions() {
        let mut map = HashMap::from([
            ("what".to_string(), "42".to_string()),
            ("who".to_string(), "me".to_string()),
        ]);
        let extensions = SaslExtensions::new(&map);

        assert_eq!(extensions.map().get("hello"), None);
        map.insert("hello".to_string(), "42".to_string());
        assert_eq!(extensions.map().get("hello"), None);
    }

    #[test]
    fn test_equality_is_identity() {
        let map = HashMap::from([("a".to_string(), "1".to_string())]);
        let first = SaslExtensions::new(&map);
        let second = SaslExtensions::new(&map);
        assert_eq!(first.map(), second.map());
        assert!(first == first);
        assert!(first != second, "distinct instances with the same values are distinct");
        assert!(SaslExtensions::empty() != SaslExtensions::empty());
    }

    #[test]
    fn test_display() {
        let map = HashMap::from([("b".to_string(), "2".to_string()), ("a".to_string(), "1".to_string())]);
        assert_eq!(
            SaslExtensions::new(&map).to_string(),
            "SaslExtensions[extensionsMap={a=1, b=2}]"
        );
        assert_eq!(SaslExtensions::empty().to_string(), "SaslExtensions[extensionsMap={}]");
    }
}
