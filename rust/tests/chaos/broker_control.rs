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

//! Broker fault-injection control for the chaos harness: clean and unclean
//! stops, restarts, and the waits for a broker to be back. This is the
//! translation of librdkafka's trivup `broker.stop(force=...)` /
//! `broker.start()` / `broker.wait_operational()` — see
//! `design/current/chaos-fault-injection-harness.md` §1.
//!
//! Test-only infrastructure with no Java counterpart (see the DoD #7 note in
//! the design doc).

use std::process::ExitStatus;
use std::time::{Duration, Instant};

use confluent_kafka::admin::Admin;

use super::broker_processes::BrokerProcesses;

/// How long a clean stop lets the broker shut down before it is killed. A
/// controlled shutdown moves every partition leadership off the broker and
/// flushes its logs, which can take well over 10 s under a heavy produce load.
pub const CLEAN_STOP_GRACE: Duration = Duration::from_secs(120);

/// Whether the exit status of a broker asked to stop means that it shut down by
/// itself: 0, or 143 (128 + SIGTERM, the JVM's exit code after its shutdown
/// hooks ran). `None` is a broker killed when the grace ran out.
fn is_clean_stop(status: Option<ExitStatus>) -> bool {
    matches!(status.and_then(|status| status.code()), Some(0 | 143))
}

/// How a broker is taken down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopKind {
    /// Graceful: SIGTERM and a grace period ([`CLEAN_STOP_GRACE`]), so the
    /// broker runs its KRaft shutdown (flush + controlled leadership handoff)
    /// before exiting. The trivup `force=False` analog.
    Clean,
    /// Forceful: SIGKILL — no flush, no handoff; the controller must detect the
    /// lost session and re-elect. The trivup `force=True` analog.
    Unclean,
}

/// Controls the brokers of a chaos cluster for fault injection. Brokers are
/// addressed by their `node.id`, which starts at 1.
pub struct BrokerControl<'a> {
    cluster: &'a BrokerProcesses,
}

impl<'a> BrokerControl<'a> {
    /// Create a controller over `cluster`'s brokers.
    pub fn new(cluster: &'a BrokerProcesses) -> Self {
        Self { cluster }
    }

    /// Stop a broker, cleanly (SIGTERM) or uncleanly (SIGKILL).
    ///
    /// A broker still running [`CLEAN_STOP_GRACE`] after SIGTERM is killed.
    /// Such a stop, or one the broker ended with a failure, was in fact
    /// unclean: that is logged as a WARN and reported by returning `false`. An
    /// [`StopKind::Unclean`] stop always returns `true`.
    pub async fn stop(&self, node_id: u16, kind: StopKind) -> bool {
        if kind == StopKind::Unclean {
            self.cluster.kill(node_id).await;
            return true;
        }
        let status = self.cluster.terminate(node_id, CLEAN_STOP_GRACE).await;
        let clean = is_clean_stop(status);
        if !clean {
            eprintln!(
                "chaos: WARN clean stop of broker {node_id} was NOT clean: {}",
                status.map_or_else(
                    || format!("killed after a {CLEAN_STOP_GRACE:?} grace, so no controlled shutdown"),
                    |status| status.to_string()
                )
            );
        }
        clean
    }

    /// Start a previously-stopped broker. It rejoins the KRaft quorum with
    /// the same node id and catches up on metadata.
    pub fn start(&self, node_id: u16) {
        self.cluster.start_broker(node_id);
    }

    /// Wait until the process of the broker's last [`start`](Self::start) has
    /// logged `Kafka Server started`. Returns `false` on timeout.
    ///
    /// Use this after [`BrokerControl::start`] rather than relying on
    /// [`BrokerControl::wait_operational`] alone: a broker killed moments ago
    /// stays in `describe_cluster().nodes()` until its controller session
    /// expires (~9 s), so presence there can be observed before the restarted
    /// process is up at all. The log line is written by the new process only.
    pub async fn wait_server_started(&self, node_id: u16, timeout: Duration) -> bool {
        self.cluster.wait_started(node_id, timeout).await
    }

    /// Wait until `admin` reports `node_id` present in the cluster's broker
    /// set — the `broker.wait_operational()` analog. Returns `false` on
    /// timeout.
    ///
    /// Presence in `describe_cluster().nodes()` means the broker has
    /// re-registered with the controller quorum and is answering metadata,
    /// which is the readiness signal the harness gates its next action on.
    pub async fn wait_operational(&self, admin: &dyn Admin, node_id: u16, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            // Bound each describe attempt so a hung RPC on a degraded cluster
            // cannot stall the loop past `deadline`. Without this, the admin
            // client can retry `describe_cluster` internally forever and control
            // never reaches the deadline check below — the loop's `timeout` would
            // be silently ineffective.
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let attempt = remaining.min(Duration::from_secs(5));
            let result = admin.describe_cluster();
            let node_future = result.nodes();
            let describe = node_future.get();
            if let Ok(Ok(nodes)) = tokio::time::timeout(attempt, describe).await
                && nodes.iter().any(|n| n.id() == i32::from(node_id))
            {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::process::ExitStatusExt;

    use super::*;

    #[test]
    fn only_a_self_shutdown_is_a_clean_stop() {
        let exited = |code: i32| Some(ExitStatus::from_raw(code << 8));
        assert!(is_clean_stop(exited(0)));
        assert!(is_clean_stop(exited(143)));
        assert!(!is_clean_stop(exited(1)));
        // Ended by SIGKILL.
        assert!(!is_clean_stop(Some(ExitStatus::from_raw(9))));
        assert!(!is_clean_stop(None));
    }
}
