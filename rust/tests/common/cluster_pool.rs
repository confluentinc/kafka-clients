// Copyright 2025 Confluent Inc.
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

//! Shared cluster instance registry for integration tests.
//!
//! A process-global pool mapping [`ClusterConfig`] to a running
//! [`KafkaCluster`]. All tests requesting the same configuration share one
//! cluster, so that starting it is paid once.
//!
//! Thread safety is achieved through `Mutex` + `tokio::sync::OnceCell`:
//! - The `Mutex` protects the pool map (held briefly, only to look up or
//!   insert a `OnceCell`).
//! - The `OnceCell` ensures that exactly one task starts the cluster;
//!   all other callers await its completion.
//!
//! # Bounded residency
//!
//! The pool aims to keep [`TARGET_LIVE_CLUSTERS`] clusters running, evicting
//! the least-recently-used *idle* cluster to make room. It is a target rather
//! than a hard ceiling — see the constant for why. The clusters share the test
//! server's JVM, and so its heap and its processor time.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use super::cluster_config::ClusterConfig;
use super::kafka_cluster::KafkaCluster;

use tokio::sync::OnceCell;

/// Type alias for the cluster pool's inner value: a once-cell holding a shared cluster.
type ClusterCell = Arc<OnceCell<Arc<KafkaCluster>>>;

/// Target number of clusters kept running simultaneously.
///
/// Starting a new cluster first evicts least-recently-used clusters that no
/// test is holding. This is a **target, not a ceiling**: eviction can only
/// reclaim idle clusters, so when every live cluster is in use the new one is
/// started anyway rather than waiting. Nothing serializes that check either,
/// so concurrent misses can each overshoot — the hard upper bound remains the
/// number of distinct [`ClusterConfig`]s in the suite.
///
/// Blocking instead would *not* deadlock (no test holds two clusters at once
/// — each creates exactly one `TestContext`, which releases its cluster when
/// the test ends), but it would serialize the suite behind a resource limit.
const TARGET_LIVE_CLUSTERS: usize = 5;

/// One pool slot: the cell plus the LRU stamp of its last request.
struct PoolEntry {
    cell: ClusterCell,
    /// Value of [`LRU_CLOCK`] when this config was last requested.
    last_used: u64,
}

/// Monotonic counter stamped onto [`PoolEntry::last_used`] on every request.
/// A counter rather than a clock so ordering is exact and test-independent.
static LRU_CLOCK: AtomicU64 = AtomicU64::new(0);

/// Process-global pool of shared Kafka cluster instances.
///
/// Each unique `ClusterConfig` gets at most one running cluster. What is left
/// in it when the process exits needs no cleanup, since the test server exits
/// too, unless it is a reused one (`KAFKA_TEST_SERVER_ADDRESS`), which keeps
/// them until it is restarted.
static CLUSTER_POOL: LazyLock<Mutex<HashMap<ClusterConfig, PoolEntry>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Evicts least-recently-used idle clusters until at most `keep` remain live.
///
/// A cluster is *idle* — and therefore safe to evict — only when both:
///   - the pool holds the sole reference to its [`KafkaCluster`]
///     (`Arc::strong_count == 1`), i.e. no `TestContext` is using it, and
///   - the pool holds the sole reference to its [`ClusterCell`], i.e. no task
///     has taken the cell out of the map and is about to `get_or_init` it.
///
/// The second check closes a race: a concurrent [`get_or_create`] clones the
/// cell, releases the lock, and only *then* reads the cluster out of it.
/// Without it we could destroy the cluster that caller is about to use.
///
/// Never blocks waiting for a cluster to become idle (see
/// [`TARGET_LIVE_CLUSTERS`]).
async fn evict_lru_until(keep: usize) {
    let evicted: Vec<Arc<KafkaCluster>> = {
        let mut pool = CLUSTER_POOL.lock().expect("cluster pool lock poisoned");

        let live = pool.values().filter(|entry| entry.cell.get().is_some()).count();
        if live <= keep {
            return;
        }

        // Idle candidates, least-recently-used first.
        let mut candidates: Vec<(u64, ClusterConfig)> = pool
            .iter()
            .filter(|(_, entry)| {
                Arc::strong_count(&entry.cell) == 1
                    && entry.cell.get().is_some_and(|cluster| Arc::strong_count(cluster) == 1)
            })
            .map(|(config, entry)| (entry.last_used, config.clone()))
            .collect();
        candidates.sort_by_key(|(last_used, _)| *last_used);

        let mut evicted = Vec::new();
        for (_, config) in candidates.into_iter().take(live.saturating_sub(keep)) {
            if let Some(entry) = pool.remove(&config)
                && let Some(cluster) = entry.cell.get()
            {
                evicted.push(Arc::clone(cluster));
            }
        }
        evicted
    };

    for cluster in &evicted {
        cluster.destroy().await;
    }
}

/// Get or create a shared [`KafkaCluster`] for the given config.
///
/// The first caller with a given config starts the cluster; subsequent callers
/// await the same `OnceCell` and receive a reference to the already-running
/// cluster.
///
/// Before starting a *new* cluster the pool is trimmed to
/// [`TARGET_LIVE_CLUSTERS`] by evicting idle clusters, least-recently-used
/// first.
pub async fn get_or_create(config: &ClusterConfig) -> Arc<KafkaCluster> {
    let (cell, already_live) = {
        let mut pool = CLUSTER_POOL.lock().expect("cluster pool lock poisoned");
        let stamp = LRU_CLOCK.fetch_add(1, Ordering::Relaxed);
        let entry = pool
            .entry(config.clone())
            .or_insert_with(|| PoolEntry { cell: Arc::new(OnceCell::new()), last_used: stamp });
        entry.last_used = stamp;
        (Arc::clone(&entry.cell), entry.cell.get().is_some())
    };

    // Only a cluster we are about to start adds to residency; an existing one
    // is already counted. Trim to `TARGET_LIVE_CLUSTERS - 1` so this one fits.
    if !already_live {
        evict_lru_until(TARGET_LIVE_CLUSTERS.saturating_sub(1)).await;
    }

    cell.get_or_init(|| async { Arc::new(KafkaCluster::start_with_config(config).await) })
        .await
        .clone()
}
