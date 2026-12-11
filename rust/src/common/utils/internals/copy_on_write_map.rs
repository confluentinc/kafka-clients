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

//! A simple read-optimized map that synchronizes only writes and does a full copy
//! on each modification.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, RwLock};

/// A simple read-optimized map implementation that synchronizes only writes and
/// does a full copy on each modification.
///
/// Through the `ConcurrentMapBenchmark`, Java observed that in scenarios where write
/// operations (i.e. `computeIfAbsent`) constitute 10%, the get performance of
/// `CopyOnWriteMap` is lower compared to `ConcurrentHashMap`. However, when
/// iterating over `entrySet` and `values`, `CopyOnWriteMap` performs better than
/// `ConcurrentHashMap`.
///
/// Java's `volatile Map` field is an `Arc<HashMap>` swapped under a read-write lock,
/// held only to read or replace the `Arc`, never during a copy. A reader takes
/// the current map with one reference-count increment and walks it without any
/// lock, so iterating allocates nothing (a sharded map's iterator allocates a
/// guard per shard). Values are cloned out of the map, so `V` is usually an
/// `Arc`; Java's methods taking `Object` take the key type here.
#[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap")]
pub(crate) struct CopyOnWriteMap<K, V> {
    /// Java's `volatile Map<K, V> map`.
    map: RwLock<Arc<HashMap<K, V>>>,
    /// Java's `synchronized` on the writers.
    writes: Mutex<()>,
}

impl<K: Eq + Hash + Clone, V: Clone> Default for CopyOnWriteMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash + Clone, V: Clone> CopyOnWriteMap<K, V> {
    /// An empty map.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#CopyOnWriteMap()")]
    pub(crate) fn new() -> Self {
        Self::with_map(HashMap::new())
    }

    /// A map holding the given entries.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#CopyOnWriteMap(Map)")]
    pub(crate) fn with_map(map: HashMap<K, V>) -> Self {
        Self { map: RwLock::new(Arc::new(map)), writes: Mutex::new(()) }
    }

    /// The current map: Java's read of the `volatile` field.
    fn current(&self) -> Arc<HashMap<K, V>> {
        Arc::clone(&self.map.read().unwrap_or_else(|poisoned| poisoned.into_inner()))
    }

    /// Replaces the current map; called with `writes` held.
    fn set(&self, map: HashMap<K, V>) {
        *self.map.write().unwrap_or_else(|poisoned| poisoned.into_inner()) = Arc::new(map);
    }

    /// Takes the writers' lock, Java's `synchronized`.
    fn lock_writes(&self) -> std::sync::MutexGuard<'_, ()> {
        self.writes.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether the map holds `k`.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#containsKey")]
    pub(crate) fn contains_key<Q>(&self, k: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.map.read().unwrap_or_else(|poisoned| poisoned.into_inner()).contains_key(k)
    }

    /// Whether any key maps to `v`.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#containsValue")]
    pub(crate) fn contains_value(&self, v: &V) -> bool
    where
        V: PartialEq,
    {
        self.current().values().any(|value| value == v)
    }

    /// The entries, as the map stood when called: later writes do not change it.
    ///
    /// Java's `entrySet()`, `keySet()` and `values()` are views of the same
    /// unmodifiable map; this returns that map, which gives all three.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#entrySet")]
    pub(crate) fn entry_set(&self) -> Arc<HashMap<K, V>> {
        self.current()
    }

    /// The value of `k`, `None` when absent.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#get")]
    pub(crate) fn get<Q>(&self, k: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.map.read().unwrap_or_else(|poisoned| poisoned.into_inner()).get(k).cloned()
    }

    /// Whether the map is empty.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#isEmpty")]
    pub(crate) fn is_empty(&self) -> bool {
        self.map.read().unwrap_or_else(|poisoned| poisoned.into_inner()).is_empty()
    }

    /// The number of entries.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#size")]
    pub(crate) fn size(&self) -> usize {
        self.map.read().unwrap_or_else(|poisoned| poisoned.into_inner()).len()
    }

    /// Removes every entry.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#clear")]
    pub(crate) fn clear(&self) {
        let _writes = self.lock_writes();
        self.set(HashMap::new());
    }

    /// Maps `k` to `v`, returning the previous value.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#put")]
    pub(crate) fn put(&self, k: K, v: V) -> Option<V> {
        let _writes = self.lock_writes();
        self.put_locked(k, v)
    }

    fn put_locked(&self, k: K, v: V) -> Option<V> {
        let mut copy = HashMap::clone(&self.current());
        let prev = copy.insert(k, v);
        self.set(copy);
        prev
    }

    /// Copies every entry of `entries` into the map.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#putAll")]
    pub(crate) fn put_all(&self, entries: impl IntoIterator<Item = (K, V)>) {
        let _writes = self.lock_writes();
        let mut copy = HashMap::clone(&self.current());
        copy.extend(entries);
        self.set(copy);
    }

    /// Removes `key`, returning its value.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#remove(Object)")]
    pub(crate) fn remove<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let _writes = self.lock_writes();
        self.remove_locked(key)
    }

    fn remove_locked<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let mut copy = HashMap::clone(&self.current());
        let prev = copy.remove(key);
        self.set(copy);
        prev
    }

    /// Maps `k` to `v` unless it is already mapped, returning the value it had
    /// (`None` when `v` was inserted).
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#putIfAbsent")]
    pub(crate) fn put_if_absent(&self, k: K, v: V) -> Option<V> {
        let _writes = self.lock_writes();
        match self.get(&k) {
            Some(existing) => Some(existing),
            None => self.put_locked(k, v),
        }
    }

    /// Removes `k` only when it maps to `v`, returning whether it did.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#remove(Object,Object)")]
    pub(crate) fn remove_with_k_v(&self, k: &K, v: &V) -> bool
    where
        V: PartialEq,
    {
        let _writes = self.lock_writes();
        if self.get(k).is_some_and(|current| current == *v) {
            self.remove_locked(k);
            true
        } else {
            false
        }
    }

    /// Replaces the value of `k` only when it is `original`, returning whether it did.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#replace(K,V,V)")]
    pub(crate) fn replace_with_original_replacement(&self, k: K, original: &V, replacement: V) -> bool
    where
        V: PartialEq,
    {
        let _writes = self.lock_writes();
        if self.get(&k).is_some_and(|current| current == *original) {
            self.put_locked(k, replacement);
            true
        } else {
            false
        }
    }

    /// Replaces the value of `k` when it is mapped, returning the previous value.
    #[doc(alias = "org.apache.kafka.common.utils.internals.CopyOnWriteMap#replace(K,V)")]
    pub(crate) fn replace_with_v(&self, k: K, v: V) -> Option<V> {
        let _writes = self.lock_writes();
        if self.contains_key(&k) {
            self.put_locked(k, v)
        } else {
            None
        }
    }

    /// The value of `key`, computing and inserting it with `mapping_function` when
    /// absent.
    ///
    /// # Translation notes
    ///
    /// Java's `CopyOnWriteMap` inherits `ConcurrentMap#computeIfAbsent`, which reads
    /// first and inserts through `putIfAbsent` only on a miss, so a present key costs
    /// one lookup; that is what this does. The function may run on a miss whose
    /// result another writer's value then replaces, as in Java.
    #[doc(alias = "java.util.concurrent.ConcurrentMap#computeIfAbsent")]
    pub(crate) fn compute_if_absent(&self, key: K, mapping_function: impl FnOnce(&K) -> V) -> V {
        if let Some(existing) = self.get(&key) {
            return existing;
        }
        let new_value = mapping_function(&key);
        match self.put_if_absent(key, new_value.clone()) {
            Some(existing) => existing,
            None => new_value,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_put_get_remove() {
        let map: CopyOnWriteMap<String, i32> = CopyOnWriteMap::new();
        assert!(map.is_empty());
        assert_eq!(map.put("a".to_string(), 1), None);
        assert_eq!(map.put("a".to_string(), 2), Some(1));
        assert_eq!(map.get("a"), Some(2));
        assert!(map.contains_key("a"));
        assert!(map.contains_value(&2));
        assert!(!map.contains_value(&1));
        assert_eq!(map.size(), 1);
        assert_eq!(map.remove("a"), Some(2));
        assert_eq!(map.remove("a"), None);
        assert!(map.is_empty());
    }

    #[test]
    fn test_snapshot_does_not_see_later_writes() {
        let map = CopyOnWriteMap::with_map(HashMap::from([(1, 10)]));
        let snapshot = map.entry_set();
        map.put(2, 20);
        map.remove(&1);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot.get(&1), Some(&10));
        assert_eq!(map.entry_set().len(), 1);
        assert_eq!(map.get(&2), Some(20));
    }

    #[test]
    fn test_put_if_absent_and_compute_if_absent() {
        let map: CopyOnWriteMap<i32, i32> = CopyOnWriteMap::new();
        assert_eq!(map.put_if_absent(1, 10), None);
        assert_eq!(map.put_if_absent(1, 11), Some(10));
        assert_eq!(map.compute_if_absent(1, |_| panic!("present key must not compute")), 10);
        assert_eq!(map.compute_if_absent(2, |k| k * 100), 200);
        assert_eq!(map.get(&2), Some(200));
    }

    #[test]
    fn test_conditional_remove_and_replace() {
        let map = CopyOnWriteMap::with_map(HashMap::from([(1, 10)]));
        assert!(!map.remove_with_k_v(&1, &11));
        assert!(!map.replace_with_original_replacement(1, &11, 12));
        assert!(map.replace_with_original_replacement(1, &10, 12));
        assert_eq!(map.replace_with_v(1, 13), Some(12));
        assert_eq!(map.replace_with_v(2, 20), None);
        assert!(!map.contains_key(&2));
        assert!(map.remove_with_k_v(&1, &13));
        assert!(map.is_empty());
    }

    #[test]
    fn test_put_all_and_clear() {
        let map: CopyOnWriteMap<i32, i32> = CopyOnWriteMap::new();
        map.put_all([(1, 10), (2, 20)]);
        assert_eq!(map.size(), 2);
        map.clear();
        assert!(map.is_empty());
    }
}
