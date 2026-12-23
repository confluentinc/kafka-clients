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

//! A `Consumer<Vec<u8>, Vec<u8>>` implementation that tunnels every supported
//! call over gRPC to a server in another language (Python or C++), mirroring
//! [`crate::common::multilanguage_producer::MultilanguageProducer`].
//!
//! Scope: only the surface the C FFI / Python binding support is bridged
//! (poll, subscribe(topics), subscribe(SubscriptionPattern), assign,
//! commit_sync, committed, position, seek, pause/resume, *_offsets,
//! offsets_for_times, partitions_for, list_topics, current_lag, the
//! non-blocking state reads, wakeup, close and close(CloseOptions)). The timed
//! overloads of commit_sync, committed, position, beginning_offsets,
//! end_offsets and offsets_for_times forward their timeout; those of
//! partitions_for and list_topics still drop it.
//!
//! The callback-taking trait methods (`subscribe_with_topics_listener`,
//! `subscribe_with_pattern_listener`, `commit_async_*_with_callback`) return an
//! `illegal_state` error, and deliberately keep doing so even though the
//! bindings *do* bridge those callbacks now: a `dyn ConsumerRebalanceListener`
//! living in this process cannot be handed to a server in another one. Callback
//! coverage for the gRPC backends goes through
//! [`crate::common::callback_log::ConsumerCallbackLog`] instead, which asks the
//! server to register a listener built by its own binding and reads back what
//! it observed. Client-side regex subscription has nothing to bridge: Java's
//! `subscribe(Pattern ...)` overloads are not implemented in Rust at all (see
//! `Consumer`), so the only pattern form that crosses this bridge is
//! `subscribe_with_pattern`.
//!
//! The trait's blocking-in-Java methods are `async` and forward to a unary RPC
//! that the server awaits. The handful of methods that are *sync* in the trait
//! (`assignment`, `subscription`, `paused`, `group_metadata`, `wakeup`) still
//! need a server round-trip; they use `block_in_place` + `Handle::block_on`,
//! which is valid because the multilanguage tests run on the multi-thread
//! runtime.
//!
//! `group_metadata` returns a [`MultilanguageGroupMetadata`]: the id of a
//! group-metadata handle the server keeps in its store, plus the fields read
//! through it. The bindings have no `ConsumerGroupMetadata` constructor (Java
//! deprecated it), so the server-side handle is the only thing the server's
//! producer can take; `MultilanguageProducer::send_offsets_to_transaction`
//! sends the id back. Dropping the last reference releases the handle.
//!
//! Used only when `--features multilanguage-tests` is enabled.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use confluent_kafka::common::header::{RecordHeader, RecordHeaders};
use confluent_kafka::common::metrics::{KafkaMetric, Metrics, MetricsView, gauge};
use confluent_kafka::common::record::TimestampType;
use confluent_kafka::common::{Error, MetricName, MetricValue, PartitionInfo, TopicPartition};
use confluent_kafka::consumer::{
    CloseOptions, Consumer, ConsumerGroupMetadata, ConsumerHandle, ConsumerRebalanceListener, ConsumerRecord,
    ConsumerRecordOptionsBuilder, ConsumerRecords, GroupMembershipOperation, OffsetAndMetadata, OffsetAndTimestamp,
    OffsetCommitCallback, SubscriptionPattern,
};
use indexmap::IndexMap;
use multilanguage_test_server::proto::consumer_service_client::ConsumerServiceClient;
use multilanguage_test_server::proto::{self};
use tonic::transport::Channel;

use crate::common::multilanguage_producer::{
    BLOCKING_DEADLINE_MARGIN, DEFAULT_RPC_DEADLINE, kafka_error_from_proto, partition_info_from_proto,
    status_to_kafka_error,
};

/// Where each live [`MultilanguageGroupMetadata`] came from, keyed by the
/// address of the object: `(server-side handle id, backend label)`.
///
/// `send_offsets_to_transaction` receives a `&dyn ConsumerGroupMetadata`, and
/// the public trait deliberately offers no downcast. The address identifies
/// the object instead: a `&dyn` to a live object points at the same data as
/// the `Arc` that registered it, and an entry is removed before its object is
/// freed, so a stale address can never match.
static REMOTE_GROUP_METADATA: LazyLock<Mutex<HashMap<usize, (u64, &'static str)>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn metadata_address(group_metadata: &dyn ConsumerGroupMetadata) -> usize {
    group_metadata as *const dyn ConsumerGroupMetadata as *const () as usize
}

/// The server-side handle id behind `group_metadata`, which must come from a
/// consumer on the same `backend`.
///
/// Returns an `illegal_state` error for metadata built in this process (a
/// native consumer's), or from another backend: the server can only use a
/// handle it handed out itself.
pub fn remote_group_metadata_id(group_metadata: &dyn ConsumerGroupMetadata, backend: &str) -> Result<u64, Error> {
    let registry = REMOTE_GROUP_METADATA.lock().unwrap();
    match registry.get(&metadata_address(group_metadata)) {
        Some(&(id, origin)) if origin == backend => Ok(id),
        Some(&(_, origin)) => Err(Error::local_illegal_state(format!(
            "send_offsets_to_transaction on the {backend} gRPC multilanguage backend was given group metadata from the {origin} backend; get it from a consumer on the same backend"
        ))),
        None => Err(Error::local_illegal_state(format!(
            "send_offsets_to_transaction on the {backend} gRPC multilanguage backend needs group metadata from a consumer on the same backend (Consumer::group_metadata); metadata created in this process cannot cross the wire"
        ))),
    }
}

/// [`ConsumerGroupMetadata`] of a consumer living in a gRPC server: the id of
/// the server-side handle and the fields read through it.
///
/// Dropping it removes its registry entry and sends `ReleaseGroupMetadata`,
/// so the server destroys the handle. It is handed out as an
/// `Arc<dyn ConsumerGroupMetadata>`, so that happens when the last clone goes.
#[derive(Debug)]
pub struct MultilanguageGroupMetadata {
    group_id: String,
    generation_id: i32,
    member_id: String,
    group_instance_id: Option<String>,
    release: GroupMetadataRelease,
}

/// Issues `ReleaseGroupMetadata` for one handle when dropped.
struct GroupMetadataRelease {
    group_metadata_id: u64,
    client: ConsumerServiceClient<Channel>,
}

impl std::fmt::Debug for GroupMetadataRelease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupMetadataRelease")
            .field("group_metadata_id", &self.group_metadata_id)
            .finish()
    }
}

impl MultilanguageGroupMetadata {
    fn register(
        response: proto::GroupMetadataResponse,
        client: ConsumerServiceClient<Channel>,
        backend: &'static str,
    ) -> Arc<dyn ConsumerGroupMetadata> {
        let fields = response.group_metadata.unwrap_or_default();
        let metadata = Arc::new(Self {
            group_id: fields.group_id,
            generation_id: fields.generation_id,
            member_id: fields.member_id,
            group_instance_id: fields.group_instance_id,
            release: GroupMetadataRelease { group_metadata_id: response.group_metadata_id, client },
        });
        REMOTE_GROUP_METADATA.lock().unwrap().insert(
            Arc::as_ptr(&metadata) as *const () as usize,
            (response.group_metadata_id, backend),
        );
        metadata
    }
}

impl ConsumerGroupMetadata for MultilanguageGroupMetadata {
    fn group_id(&self) -> &str {
        &self.group_id
    }

    fn generation_id(&self) -> i32 {
        self.generation_id
    }

    fn member_id(&self) -> &str {
        &self.member_id
    }

    fn group_instance_id(&self) -> Option<&str> {
        self.group_instance_id.as_deref()
    }
}

impl Drop for MultilanguageGroupMetadata {
    fn drop(&mut self) {
        // Unregister first, while the address is still this object's.
        REMOTE_GROUP_METADATA.lock().unwrap().remove(&metadata_address(self));
    }
}

impl Drop for GroupMetadataRelease {
    fn drop(&mut self) {
        // Outside a runtime (the test's runtime is gone) nothing can reach the
        // server; it frees the handle when the session ends.
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut client = self.client.clone();
        let req = proto::ReleaseGroupMetadataRequest { group_metadata_id: self.group_metadata_id };
        // Best effort, like `wakeup`: a failed release only leaks the handle
        // until the server exits.
        let release = async move {
            let _ = client.release_group_metadata(req).await;
        };
        match handle.runtime_flavor() {
            // Same pattern as `MultilanguageConsumer::block`.
            tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| handle.block_on(release));
            },
            // `block_in_place` panics on a current-thread runtime.
            _ => {
                handle.spawn(release);
            },
        }
    }
}

/// gRPC-backed `Consumer` driven by an out-of-process server in another
/// language that ultimately calls the same Rust client through a binding.
pub struct MultilanguageConsumer {
    consumer_id: u64,
    /// The client for the calls that do not wait on the broker (the state
    /// reads, `wakeup`, `metrics`), with the channel's 30 s per-request timeout.
    client: ConsumerServiceClient<Channel>,
    /// The client for the calls that wait on the broker, over a channel with
    /// no per-request timeout: each request carries its own deadline
    /// ([`Self::waiting`]).
    blocking_client: ConsumerServiceClient<Channel>,
    /// [`api_deadline`] of this consumer's config.
    api_deadline: Duration,
    backend: &'static str,
}

impl MultilanguageConsumer {
    /// Connect to `channel` and create a server-side consumer from `config`
    /// (empty config selects a MockConsumer server-side). `untimed_channel`
    /// reaches the same server with no per-request timeout; the calls that
    /// wait on the broker go over it.
    pub async fn new(
        channel: Channel,
        untimed_channel: Channel,
        config: HashMap<String, String>,
        backend: &'static str,
    ) -> Result<Self, Error> {
        let api_deadline = api_deadline(&config);
        let mut client = ConsumerServiceClient::new(channel);
        let response = client
            .create_consumer(proto::CreateConsumerRequest { config })
            .await
            .map_err(|status| status_to_kafka_error(&status, backend))?
            .into_inner();
        if let Some(err) = response.error {
            return Err(kafka_error_from_proto(err));
        }
        Ok(Self {
            consumer_id: response.consumer_id,
            client,
            blocking_client: ConsumerServiceClient::new(untimed_channel),
            api_deadline,
            backend,
        })
    }

    /// `message` as a request on [`Self::blocking_client`] whose deadline
    /// covers the wait the call may make: `timeout` plus
    /// [`BLOCKING_DEADLINE_MARGIN`] for a timed overload, [`Self::api_deadline`]
    /// for an untimed one, never less than [`DEFAULT_RPC_DEADLINE`].
    fn waiting<T>(&self, message: T, timeout: Option<Duration>) -> tonic::Request<T> {
        let deadline = match timeout {
            Some(timeout) => timeout.saturating_add(BLOCKING_DEADLINE_MARGIN).max(DEFAULT_RPC_DEADLINE),
            None => self.api_deadline,
        };
        let mut request = tonic::Request::new(message);
        request.set_timeout(deadline);
        request
    }

    /// The server-local consumer id. Needed by
    /// [`crate::common::callback_log::grpc::ConsumerLog`], which drives the
    /// callback-registering RPCs and `GetCallbackLog` against the same
    /// server-side consumer.
    pub fn consumer_id(&self) -> u64 {
        self.consumer_id
    }

    fn unsupported(&self, method: &str) -> Error {
        Error::local_illegal_state(format!(
            "{} is not supported on the {} gRPC multilanguage backend (an in-process callback cannot cross the wire — use ConsumerCallbackLog)",
            method, self.backend
        ))
    }

    // ── async RPC helpers (shared by the trait methods and the sync wrappers) ──

    async fn status_rpc<Fut>(&self, fut: Fut) -> Result<(), Error>
    where
        Fut: std::future::Future<Output = Result<tonic::Response<proto::StatusResponse>, tonic::Status>>,
    {
        let response = fut.await.map_err(|s| status_to_kafka_error(&s, self.backend))?.into_inner();
        match response.error {
            Some(err) => Err(kafka_error_from_proto(err)),
            None => Ok(()),
        }
    }

    /// The plain `subscribe(topics)` or, with `pattern`, the plain
    /// `subscribe(SubscriptionPattern)`.
    async fn subscribe_rpc(&self, topics: Vec<String>, pattern: Option<&SubscriptionPattern>) -> Result<(), Error> {
        let mut client = self.blocking_client.clone();
        // with_listener stays false here: this is the listener-less form. The
        // listener-registering variant lives on ConsumerCallbackLog, since the
        // listener must be created by the server's own binding.
        let req = proto::SubscribeRequest {
            consumer_id: self.consumer_id,
            topics,
            with_listener: false,
            pattern: pattern.map(|p| p.pattern().to_string()),
        };
        self.status_rpc(client.subscribe(self.waiting(req, None))).await
    }

    async fn assign_rpc(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::AssignRequest { consumer_id: self.consumer_id, partitions: tps_to_proto(partitions) };
        self.status_rpc(client.assign(self.waiting(req, None))).await
    }

    async fn tp_list_rpc(&self, partitions: &[TopicPartition], which: TpListOp) -> Result<(), Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::TopicPartitionListRequest {
            consumer_id: self.consumer_id,
            partitions: tps_to_proto(partitions),
            timeout_ms: None,
        };
        match which {
            TpListOp::SeekToBeginning => self.status_rpc(client.seek_to_beginning(self.waiting(req, None))).await,
            TpListOp::SeekToEnd => self.status_rpc(client.seek_to_end(self.waiting(req, None))).await,
            TpListOp::Pause => self.status_rpc(client.pause(self.waiting(req, None))).await,
            TpListOp::Resume => self.status_rpc(client.resume(self.waiting(req, None))).await,
        }
    }

    async fn poll_rpc(&self, timeout: Duration) -> Result<ConsumerRecords<Vec<u8>, Vec<u8>>, Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::PollRequest { consumer_id: self.consumer_id, timeout_ms: timeout.as_millis() as i64 };
        let response = client
            .poll(self.waiting(req, Some(timeout)))
            .await
            .map_err(|s| status_to_kafka_error(&s, self.backend))?
            .into_inner();
        match response.result {
            Some(proto::poll_response::Result::Records(list)) => Ok(consumer_records_from_proto(list)),
            Some(proto::poll_response::Result::Error(e)) => Err(kafka_error_from_proto(e)),
            None => Ok(ConsumerRecords::empty()),
        }
    }

    /// `CommitSync`: `offsets` `None` is Java's `commitSync([Duration])`,
    /// `Some` its `commitSync(Map[, Duration])`, an empty map included.
    async fn commit_rpc(
        &self,
        offsets: Option<Vec<proto::OffsetMapEntry>>,
        timeout: Option<Duration>,
    ) -> Result<(), Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::CommitSyncRequest {
            consumer_id: self.consumer_id,
            with_offsets: offsets.is_some(),
            offsets: offsets.unwrap_or_default(),
            timeout_ms: timeout_ms(timeout),
        };
        self.status_rpc(client.commit_sync(self.waiting(req, timeout))).await
    }

    async fn committed_rpc(
        &self,
        partitions: &[TopicPartition],
        timeout: Option<Duration>,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::CommittedRequest {
            consumer_id: self.consumer_id,
            partitions: tps_to_proto(partitions),
            timeout_ms: timeout_ms(timeout),
        };
        let response = client
            .committed(self.waiting(req, timeout))
            .await
            .map_err(|s| status_to_kafka_error(&s, self.backend))?
            .into_inner();
        match response.result {
            Some(proto::committed_response::Result::Offsets(map)) => Ok(nullable_offset_map_from_proto(map)),
            Some(proto::committed_response::Result::Error(e)) => Err(kafka_error_from_proto(e)),
            None => Ok(HashMap::new()),
        }
    }

    async fn position_rpc(&self, partition: &TopicPartition, timeout: Option<Duration>) -> Result<i64, Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::PositionRequest {
            consumer_id: self.consumer_id,
            partition: Some(tp_to_proto(partition)),
            timeout_ms: timeout_ms(timeout),
        };
        let response = client
            .position(self.waiting(req, timeout))
            .await
            .map_err(|s| status_to_kafka_error(&s, self.backend))?
            .into_inner();
        match response.result {
            Some(proto::position_response::Result::Offset(o)) => Ok(o),
            Some(proto::position_response::Result::Error(e)) => Err(kafka_error_from_proto(e)),
            None => Err(self.empty_response("Position")),
        }
    }

    async fn long_offsets_rpc(
        &self,
        partitions: &[TopicPartition],
        end: bool,
        timeout: Option<Duration>,
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::TopicPartitionListRequest {
            consumer_id: self.consumer_id,
            partitions: tps_to_proto(partitions),
            timeout_ms: timeout_ms(timeout),
        };
        let req = self.waiting(req, timeout);
        let response = if end {
            client.end_offsets(req).await
        } else {
            client.beginning_offsets(req).await
        }
        .map_err(|s| status_to_kafka_error(&s, self.backend))?
        .into_inner();
        match response.result {
            Some(proto::long_offsets_response::Result::Offsets(map)) => Ok(long_offset_map_from_proto(map)),
            Some(proto::long_offsets_response::Result::Error(e)) => Err(kafka_error_from_proto(e)),
            None => Ok(HashMap::new()),
        }
    }

    async fn offsets_for_times_rpc(
        &self,
        timestamps_to_search: &HashMap<TopicPartition, i64>,
        timeout: Option<Duration>,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error> {
        let mut client = self.blocking_client.clone();
        let timestamps = timestamps_to_search
            .iter()
            .map(|(tp, ts)| proto::TimestampSpecEntry { partition: Some(tp_to_proto(tp)), timestamp: *ts })
            .collect();
        let req = proto::OffsetsForTimesRequest {
            consumer_id: self.consumer_id,
            timestamps,
            timeout_ms: timeout_ms(timeout),
        };
        let response = client
            .offsets_for_times(self.waiting(req, timeout))
            .await
            .map_err(|s| status_to_kafka_error(&s, self.backend))?
            .into_inner();
        match response.result {
            Some(proto::offset_and_timestamp_response::Result::Offsets(map)) => {
                Ok(offset_and_timestamp_map_from_proto(map))
            },
            Some(proto::offset_and_timestamp_response::Result::Error(e)) => Err(kafka_error_from_proto(e)),
            None => Ok(HashMap::new()),
        }
    }

    async fn close_rpc(&self, options: Option<&CloseOptions>) -> Result<(), Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::ConsumerCloseRequest {
            consumer_id: self.consumer_id,
            group_membership_operation: options
                .map(|o| group_membership_operation_name(o.group_membership_operation()).to_string()),
            close_timeout_ms: timeout_ms(options.and_then(CloseOptions::timeout)),
        };
        // Without a timeout, close waits up to Java's 30 s default, within
        // `api_deadline`.
        let req = self.waiting(req, options.and_then(CloseOptions::timeout));
        self.status_rpc(client.close(req)).await
    }

    async fn partitions_for_rpc(&self, topic: &str) -> Result<Vec<PartitionInfo>, Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::ConsumerPartitionsForRequest { consumer_id: self.consumer_id, topic: topic.to_string() };
        let response = client
            .partitions_for(self.waiting(req, None))
            .await
            .map_err(|s| status_to_kafka_error(&s, self.backend))?
            .into_inner();
        if let Some(err) = response.error {
            return Err(kafka_error_from_proto(err));
        }
        Ok(response.partitions.into_iter().map(partition_info_from_proto).collect())
    }

    fn empty_response(&self, rpc: &str) -> Error {
        Error::local_illegal_state(format!("{} backend returned empty {} response", self.backend, rpc))
    }

    /// Run an async RPC to completion from a sync trait method. Valid on the
    /// multi-thread runtime the multilanguage tests use.
    fn block<T>(&self, fut: impl std::future::Future<Output = T>) -> T {
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(fut))
    }
}

enum TpListOp {
    SeekToBeginning,
    SeekToEnd,
    Pause,
    Resume,
}

impl Consumer<Vec<u8>, Vec<u8>> for MultilanguageConsumer {
    // ── non-blocking state reads (sync in the trait) ──
    fn assignment(&mut self) -> HashSet<TopicPartition> {
        let mut client = self.client.clone();
        let id = self.consumer_id;
        let backend = self.backend;
        self.block(async move {
            let resp = client
                .assignment(proto::ConsumerIdRequest { consumer_id: id })
                .await
                .map_err(|s| status_to_kafka_error(&s, backend))
                .expect("assignment RPC failed")
                .into_inner();
            match resp.result {
                Some(proto::topic_partition_list_response::Result::Partitions(list)) => {
                    list.partitions.into_iter().map(tp_from_proto).collect()
                },
                Some(proto::topic_partition_list_response::Result::Error(err)) => {
                    panic!("{backend} backend failed assignment: {}", kafka_error_from_proto(err))
                },
                None => HashSet::new(),
            }
        })
    }

    fn subscription(&mut self) -> HashSet<String> {
        let mut client = self.client.clone();
        let id = self.consumer_id;
        let backend = self.backend;
        self.block(async move {
            let resp = client
                .subscription(proto::ConsumerIdRequest { consumer_id: id })
                .await
                .map_err(|s| status_to_kafka_error(&s, backend))
                .expect("subscription RPC failed")
                .into_inner();
            match resp.result {
                Some(proto::subscription_response::Result::Topics(list)) => list.values.into_iter().collect(),
                Some(proto::subscription_response::Result::Error(err)) => {
                    panic!("{backend} backend failed subscription: {}", kafka_error_from_proto(err))
                },
                None => HashSet::new(),
            }
        })
    }

    fn paused(&mut self) -> HashSet<TopicPartition> {
        let mut client = self.client.clone();
        let id = self.consumer_id;
        let backend = self.backend;
        self.block(async move {
            let resp = client
                .paused(proto::ConsumerIdRequest { consumer_id: id })
                .await
                .map_err(|s| status_to_kafka_error(&s, backend))
                .expect("paused RPC failed")
                .into_inner();
            match resp.result {
                Some(proto::topic_partition_list_response::Result::Partitions(list)) => {
                    list.partitions.into_iter().map(tp_from_proto).collect()
                },
                Some(proto::topic_partition_list_response::Result::Error(err)) => {
                    panic!("{backend} backend failed paused: {}", kafka_error_from_proto(err))
                },
                None => HashSet::new(),
            }
        })
    }

    fn group_metadata(&mut self) -> Arc<dyn ConsumerGroupMetadata> {
        let mut client = self.client.clone();
        let id = self.consumer_id;
        let backend = self.backend;
        let response = self.block(async move {
            client
                .group_metadata(proto::ConsumerIdRequest { consumer_id: id })
                .await
                .map_err(|s| status_to_kafka_error(&s, backend))
                .expect("group_metadata RPC failed")
                .into_inner()
        });
        // The trait method is infallible, as in Java; a server-side failure
        // (e.g. an unknown consumer id) is a harness bug.
        if let Some(err) = response.error {
            panic!("{backend} backend failed group_metadata: {}", kafka_error_from_proto(err));
        }
        MultilanguageGroupMetadata::register(response, self.client.clone(), backend)
    }

    async fn current_lag(&mut self, topic_partition: &TopicPartition) -> Result<Option<i64>, Error> {
        // Java's currentLag does not wait for a remote call (though it may send a
        // LIST_OFFSETS for an unknown end offset), but the consumer lives in the
        // server, so it is one CurrentLag round trip. Java can fail here:
        // IllegalStateException for an unassigned partition or a closed consumer,
        // TimeoutException past default.api.timeout.ms, ConcurrentModificationException;
        // the trait carries them as the `Result`'s error.
        let mut client = self.blocking_client.clone();
        let req =
            proto::CurrentLagRequest { consumer_id: self.consumer_id, partition: Some(tp_to_proto(topic_partition)) };
        let backend = self.backend;
        let resp = client
            .current_lag(self.waiting(req, None))
            .await
            .map_err(|s| status_to_kafka_error(&s, backend))?
            .into_inner();
        if let Some(err) = resp.error {
            return Err(kafka_error_from_proto(err));
        }
        Ok(resp.lag)
    }

    fn wakeup(&self) {
        let mut client = self.client.clone();
        let id = self.consumer_id;
        // Best-effort: ignore transport/None result. wakeup never errors in Java.
        self.block(async move {
            let _ = client.wakeup(proto::ConsumerIdRequest { consumer_id: id }).await;
        });
    }

    fn handle(&self) -> ConsumerHandle {
        // A `ConsumerHandle` can only be built by the client crate
        // (`ConsumerHandle::for_async` / `for_mock` are `pub(crate)`), and this
        // backend's consumer lives out-of-process behind gRPC, so there is no
        // local state to hand out. Same stance as the `wakeup_handle()` this
        // replaced. `wakeup()` itself IS supported — see the sync `wakeup` above,
        // which issues a `Wakeup` RPC.
        unimplemented!("handle() is not supported on the gRPC multilanguage backend; use wakeup() directly")
    }

    fn metrics(&self) -> MetricsView {
        // Added to the `Consumer` trait by Milestone-9 Phase M7, and wired
        // through to the backend's real registry over the `Metrics` RPC — this
        // is a live consumer in another language, NOT a mock, so reporting an
        // empty map would misreport its state.
        //
        // Each entry is rebuilt locally as a `gauge::new` gauge returning the value
        // the backend measured while serving the RPC. That is snapshot, not
        // live, semantics: a live cross-process view would need an RPC per
        // read, so this test backend does not keep `Consumer::metrics`'s
        // live-view contract.
        let mut client = self.client.clone();
        let id = self.consumer_id;
        let backend = self.backend;
        MetricsView::from(self.block(async move {
            let resp = client
                .metrics(proto::ConsumerIdRequest { consumer_id: id })
                .await
                .map_err(|s| status_to_kafka_error(&s, backend))
                .expect("metrics RPC failed")
                .into_inner();
            match resp.result {
                Some(proto::metrics_response::Result::Metrics(list)) => {
                    list.metrics.into_iter().map(metric_from_proto).collect()
                },
                Some(proto::metrics_response::Result::Error(e)) => {
                    panic!("metrics failed on the {backend} backend: {}", kafka_error_from_proto(e))
                },
                None => HashMap::new(),
            }
        }))
    }

    // ── subscription / assignment ──
    async fn subscribe_with_topics(&mut self, topics: Vec<String>) -> Result<(), Error> {
        self.subscribe_rpc(topics, None).await
    }

    async fn subscribe_with_topics_listener(
        &mut self,
        _topics: Vec<String>,
        _listener: Arc<dyn ConsumerRebalanceListener>,
    ) -> Result<(), Error> {
        Err(self.unsupported("subscribe_with_topics_listener"))
    }

    async fn subscribe_with_pattern(&mut self, pattern: SubscriptionPattern) -> Result<(), Error> {
        self.subscribe_rpc(Vec::new(), Some(&pattern)).await
    }

    async fn subscribe_with_pattern_listener(
        &mut self,
        _pattern: SubscriptionPattern,
        _listener: Arc<dyn ConsumerRebalanceListener>,
    ) -> Result<(), Error> {
        Err(self.unsupported("subscribe_with_pattern_listener"))
    }

    async fn assign(&mut self, partitions: Vec<TopicPartition>) -> Result<(), Error> {
        self.assign_rpc(&partitions).await
    }

    async fn unsubscribe(&mut self) -> Result<(), Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::ConsumerIdRequest { consumer_id: self.consumer_id };
        self.status_rpc(client.unsubscribe(self.waiting(req, None))).await
    }

    // ── poll ──
    async fn poll(&mut self, timeout: Duration) -> Result<ConsumerRecords<Vec<u8>, Vec<u8>>, Error> {
        self.poll_rpc(timeout).await
    }

    // ── commit ──
    async fn commit_sync(&mut self) -> Result<(), Error> {
        self.commit_rpc(None, None).await
    }

    async fn commit_sync_with_timeout(&mut self, timeout: Duration) -> Result<(), Error> {
        self.commit_rpc(None, Some(timeout)).await
    }

    async fn commit_sync_with_offsets(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
    ) -> Result<(), Error> {
        self.commit_rpc(Some(offset_map_to_proto(&offsets)), None).await
    }

    async fn commit_sync_with_offsets_timeout(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        timeout: Duration,
    ) -> Result<(), Error> {
        self.commit_rpc(Some(offset_map_to_proto(&offsets)), Some(timeout)).await
    }

    async fn commit_async(&mut self) -> Result<(), Error> {
        // Mapped to a synchronous commit server-side; the offset ends up
        // committed. Tests that depend on async-not-yet-committed timing are
        // native-Rust-only and never reach this backend.
        self.commit_rpc(None, None).await
    }

    async fn commit_async_with_callback(&mut self, _callback: Arc<dyn OffsetCommitCallback>) -> Result<(), Error> {
        Err(self.unsupported("commit_async_with_callback"))
    }

    async fn commit_async_with_offsets_callback(
        &mut self,
        _offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        _callback: Arc<dyn OffsetCommitCallback>,
    ) -> Result<(), Error> {
        Err(self.unsupported("commit_async_with_offsets_callback"))
    }

    // ── seek ──
    async fn seek_with_offset(&mut self, partition: TopicPartition, offset: i64) -> Result<(), Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::SeekRequest {
            consumer_id: self.consumer_id,
            partition: Some(tp_to_proto(&partition)),
            offset,
            leader_epoch: None,
            metadata: None,
        };
        self.status_rpc(client.seek(self.waiting(req, None))).await
    }

    async fn seek_with_offset_and_metadata(
        &mut self,
        partition: TopicPartition,
        offset_and_metadata: OffsetAndMetadata,
    ) -> Result<(), Error> {
        let mut client = self.blocking_client.clone();
        let req = proto::SeekRequest {
            consumer_id: self.consumer_id,
            partition: Some(tp_to_proto(&partition)),
            offset: offset_and_metadata.offset(),
            leader_epoch: offset_and_metadata.leader_epoch(),
            metadata: Some(offset_and_metadata.metadata().to_string()),
        };
        self.status_rpc(client.seek(self.waiting(req, None))).await
    }

    async fn seek_to_beginning(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        self.tp_list_rpc(partitions, TpListOp::SeekToBeginning).await
    }

    async fn seek_to_end(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        self.tp_list_rpc(partitions, TpListOp::SeekToEnd).await
    }

    // ── position / committed ──
    async fn position(&mut self, partition: &TopicPartition) -> Result<i64, Error> {
        self.position_rpc(partition, None).await
    }

    async fn position_with_timeout(&mut self, partition: &TopicPartition, timeout: Duration) -> Result<i64, Error> {
        self.position_rpc(partition, Some(timeout)).await
    }

    async fn committed(
        &mut self,
        partitions: &[TopicPartition],
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error> {
        self.committed_rpc(partitions, None).await
    }

    async fn committed_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error> {
        self.committed_rpc(partitions, Some(timeout)).await
    }

    // ── metadata ──
    async fn partitions_for(&mut self, topic: &str) -> Result<Vec<PartitionInfo>, Error> {
        self.partitions_for_rpc(topic).await
    }

    async fn partitions_for_with_timeout(
        &mut self,
        topic: &str,
        _timeout: Duration,
    ) -> Result<Vec<PartitionInfo>, Error> {
        self.partitions_for_rpc(topic).await
    }

    async fn list_topics(&mut self) -> Result<HashMap<String, Vec<PartitionInfo>>, Error> {
        let mut client = self.blocking_client.clone();
        let response = client
            .list_topics(self.waiting(proto::ConsumerIdRequest { consumer_id: self.consumer_id }, None))
            .await
            .map_err(|s| status_to_kafka_error(&s, self.backend))?
            .into_inner();
        match response.result {
            Some(proto::list_topics_response::Result::Topics(listing)) => Ok(topic_listing_from_proto(listing)),
            Some(proto::list_topics_response::Result::Error(e)) => Err(kafka_error_from_proto(e)),
            None => Ok(HashMap::new()),
        }
    }

    async fn list_topics_with_timeout(
        &mut self,
        _timeout: Duration,
    ) -> Result<HashMap<String, Vec<PartitionInfo>>, Error> {
        self.list_topics().await
    }

    // ── offsets lookup ──
    async fn offsets_for_times(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error> {
        self.offsets_for_times_rpc(&timestamps_to_search, None).await
    }

    async fn offsets_for_times_with_timeout(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error> {
        self.offsets_for_times_rpc(&timestamps_to_search, Some(timeout)).await
    }

    async fn beginning_offsets(
        &mut self,
        partitions: &[TopicPartition],
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        self.long_offsets_rpc(partitions, false, None).await
    }

    async fn beginning_offsets_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        self.long_offsets_rpc(partitions, false, Some(timeout)).await
    }

    async fn end_offsets(&mut self, partitions: &[TopicPartition]) -> Result<HashMap<TopicPartition, i64>, Error> {
        self.long_offsets_rpc(partitions, true, None).await
    }

    async fn end_offsets_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        self.long_offsets_rpc(partitions, true, Some(timeout)).await
    }

    // ── flow control ──
    async fn pause(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        self.tp_list_rpc(partitions, TpListOp::Pause).await
    }

    async fn resume(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        self.tp_list_rpc(partitions, TpListOp::Resume).await
    }

    async fn enforce_rebalance(&mut self) -> Result<(), Error> {
        Err(self.unsupported("enforce_rebalance"))
    }

    async fn enforce_rebalance_with_reason(&mut self, _reason: &str) -> Result<(), Error> {
        Err(self.unsupported("enforce_rebalance_with_reason"))
    }

    // ── lifecycle ──
    async fn close(&mut self) -> Result<(), Error> {
        self.close_rpc(None).await
    }

    async fn close_with_options(&mut self, options: CloseOptions) -> Result<(), Error> {
        // Java's close(CloseOptions): the server builds the binding's own
        // CloseOptions from the operation name and the timeout.
        self.close_rpc(Some(&options)).await
    }
}

// ---------------------------------------------------------------------------
// Wire <-> domain conversions
// ---------------------------------------------------------------------------

/// The deadline of an untimed consumer call that waits on the broker: the
/// longest wait the native call may legitimately make under `config`, plus
/// [`BLOCKING_DEADLINE_MARGIN`], and never less than [`DEFAULT_RPC_DEADLINE`].
///
/// The longest wait is the larger of `default.api.timeout.ms` (what Java's
/// untimed `commitSync`, `position`, `committed`, `seek` and the offset
/// lookups wait) and `request.timeout.ms` (one request in flight), each at
/// Java's default (60 s, 30 s) when the config does not set it. The two are
/// equal to the channel's 30 s timeout at their defaults only by accident: a
/// single coordinator request that times out during a broker bounce takes
/// the whole of `request.timeout.ms`, after which the call still retries
/// within `default.api.timeout.ms`.
fn api_deadline(config: &HashMap<String, String>) -> Duration {
    let ms = |key: &str, default: u64| config.get(key).and_then(|v| v.trim().parse::<u64>().ok()).unwrap_or(default);
    let longest = ms("default.api.timeout.ms", 60_000).max(ms("request.timeout.ms", 30_000));
    Duration::from_millis(longest)
        .saturating_add(BLOCKING_DEADLINE_MARGIN)
        .max(DEFAULT_RPC_DEADLINE)
}

/// A timed overload's `Duration` as the wire's optional milliseconds; `None`
/// selects the overload without a timeout.
fn timeout_ms(timeout: Option<Duration>) -> Option<i64> {
    timeout.map(|t| i64::try_from(t.as_millis()).unwrap_or(i64::MAX))
}

/// Java's `CloseOptions.GroupMembershipOperation` constant name, which is what
/// crosses the wire (the enum has no numeric id).
fn group_membership_operation_name(operation: GroupMembershipOperation) -> &'static str {
    match operation {
        GroupMembershipOperation::LeaveGroup => "LEAVE_GROUP",
        GroupMembershipOperation::RemainInGroup => "REMAIN_IN_GROUP",
        GroupMembershipOperation::Default => "DEFAULT",
        other => panic!("GroupMembershipOperation {other:?} has no name on the wire yet"),
    }
}

pub(crate) fn tp_to_proto(tp: &TopicPartition) -> proto::TopicPartition {
    proto::TopicPartition { topic: tp.topic().to_string(), partition: tp.partition() }
}

fn tps_to_proto(tps: &[TopicPartition]) -> Vec<proto::TopicPartition> {
    tps.iter().map(tp_to_proto).collect()
}

fn tp_from_proto(tp: proto::TopicPartition) -> TopicPartition {
    TopicPartition::new(tp.topic, tp.partition)
}

fn offset_and_metadata_from_proto(o: proto::OffsetAndMetadata) -> OffsetAndMetadata {
    OffsetAndMetadata::with_leader_epoch_metadata(o.offset, o.leader_epoch, o.metadata)
        .expect("invalid OffsetAndMetadata from backend")
}

pub(crate) fn offset_map_to_proto(offsets: &HashMap<TopicPartition, OffsetAndMetadata>) -> Vec<proto::OffsetMapEntry> {
    offsets
        .iter()
        .map(|(tp, oam)| proto::OffsetMapEntry {
            partition: Some(tp_to_proto(tp)),
            offset: Some(proto::OffsetAndMetadata {
                offset: oam.offset(),
                metadata: oam.metadata().to_string(),
                leader_epoch: oam.leader_epoch(),
            }),
        })
        .collect()
}

/// The `committed()` map: an entry without an offset is a partition with no
/// committed offset, Java's `null` value.
fn nullable_offset_map_from_proto(map: proto::OffsetMap) -> HashMap<TopicPartition, Option<OffsetAndMetadata>> {
    map.entries
        .into_iter()
        .filter_map(|e| {
            let tp = tp_from_proto(e.partition?);
            Some((tp, e.offset.map(offset_and_metadata_from_proto)))
        })
        .collect()
}

/// Rebuilds one `metrics()` entry from its proto form.
///
/// The measured value is wrapped in a [`gauge::new`] gauge that returns the
/// snapshotted reading, so the resulting [`KafkaMetric`] satisfies the trait's
/// `Arc<KafkaMetric>` value type while preserving snapshot semantics (see
/// `MultilanguageConsumer::metrics`). A `Gauge` provider is used for every kind,
/// including `Double`: a `Measurable` would imply the value is re-derivable
/// locally from live stat state, which it is not.
fn metric_from_proto(m: proto::Metric) -> (MetricName, Arc<KafkaMetric>) {
    let tags: std::collections::BTreeMap<String, String> = m.tags.into_iter().collect();
    let name = MetricName::new(m.name, m.group, m.description, tags);
    // A `None` value means the backend sent no `value` oneof member; report 0.0
    // rather than fabricating a kind.
    let value = match m.value {
        Some(proto::metric::Value::DoubleValue(d)) => MetricValue::Double(d),
        Some(proto::metric::Value::StringValue(s)) => MetricValue::String(s),
        Some(proto::metric::Value::LongValue(l)) => MetricValue::Long(l),
        Some(proto::metric::Value::IntValue(i)) => MetricValue::Int(i),
        None => MetricValue::Double(0.0),
    };
    let provider = gauge::new(move |_config, _now| value.clone());
    // A standalone registry mints the `KafkaMetric`, as Java code obtains one
    // (its constructor is public only "for testing"); the metric outlives it.
    let metric = Metrics::new().add_metric_if_absent(name.clone(), None, Box::new(provider));
    (name, metric)
}

fn long_offset_map_from_proto(map: proto::LongOffsetMap) -> HashMap<TopicPartition, i64> {
    map.entries
        .into_iter()
        .filter_map(|e| Some((tp_from_proto(e.partition?), e.offset)))
        .collect()
}

/// The `offsets_for_times()` map: an entry without an offset is a partition
/// with no such message, Java's `null` value.
fn offset_and_timestamp_map_from_proto(
    map: proto::OffsetAndTimestampMap,
) -> HashMap<TopicPartition, Option<OffsetAndTimestamp>> {
    map.entries
        .into_iter()
        .filter_map(|e| {
            let tp = tp_from_proto(e.partition?);
            let oat = match e.offset {
                Some(o) => Some(OffsetAndTimestamp::with_leader_epoch(o.offset, o.timestamp, o.leader_epoch).ok()?),
                None => None,
            };
            Some((tp, oat))
        })
        .collect()
}

fn topic_listing_from_proto(listing: proto::TopicListing) -> HashMap<String, Vec<PartitionInfo>> {
    listing
        .topics
        .into_iter()
        .map(|entry| {
            (
                entry.topic,
                entry.partitions.into_iter().map(partition_info_from_proto).collect(),
            )
        })
        .collect()
}

fn timestamp_type_from_id(id: i32) -> TimestampType {
    match id {
        -1 => TimestampType::NoTimestampType,
        1 => TimestampType::LogAppendTime,
        _ => TimestampType::CreateTime,
    }
}

fn consumer_record_from_proto(r: proto::ConsumerRecord) -> ConsumerRecord<Vec<u8>, Vec<u8>> {
    let headers =
        RecordHeaders::with_header_iter(r.headers.into_iter().map(|h| RecordHeader::new(h.key, Some(h.value))));
    // The binding's own sizes, as it reports them: computing them here from the
    // key and value would make every size assertion pass on the gRPC arms.
    let serialized_key_size = r
        .serialized_key_size
        .expect("the gRPC server sent a ConsumerRecord without serialized_key_size (a stale server build?)");
    let serialized_value_size = r
        .serialized_value_size
        .expect("the gRPC server sent a ConsumerRecord without serialized_value_size (a stale server build?)");
    let options = ConsumerRecordOptionsBuilder::new()
        .set_topic(r.topic)
        .set_partition(r.partition)
        .set_offset(r.offset)
        .set_key(r.key)
        .set_value(r.value)
        .set_timestamp(r.timestamp)
        .set_timestamp_type(timestamp_type_from_id(r.timestamp_type))
        .set_serialized_key_size(serialized_key_size)
        .set_serialized_value_size(serialized_value_size)
        .set_headers(headers)
        .set_leader_epoch(r.leader_epoch)
        .build()
        .unwrap();
    ConsumerRecord::with_options(options)
}

/// Records bucketed by topic-partition, in the shape `ConsumerRecords::with_next_offsets` takes.
type RecordsByPartition = IndexMap<TopicPartition, Vec<ConsumerRecord<Vec<u8>, Vec<u8>>>>;

fn consumer_records_from_proto(list: proto::ConsumerRecordList) -> ConsumerRecords<Vec<u8>, Vec<u8>> {
    let mut by_partition: RecordsByPartition = IndexMap::new();
    for proto_rec in list.records {
        let tp = TopicPartition::new(proto_rec.topic.clone(), proto_rec.partition);
        by_partition.entry(tp).or_default().push(consumer_record_from_proto(proto_rec));
    }
    // next_offsets: last record offset + 1 per partition (best-effort; the
    // multilanguage tests assert on the records, not next_offsets()).
    let mut next_offsets: HashMap<TopicPartition, OffsetAndMetadata> = HashMap::new();
    for (tp, recs) in &by_partition {
        if let Some(last) = recs.last()
            && let Ok(oam) = OffsetAndMetadata::new(last.offset() + 1)
        {
            next_offsets.insert(tp.clone(), oam);
        }
    }
    ConsumerRecords::with_next_offsets(by_partition, next_offsets)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The untimed-call deadline is the longer of `default.api.timeout.ms`
    /// and `request.timeout.ms` plus the margin, at Java's defaults when
    /// unset, and never below the channel's default.
    #[test]
    fn api_deadline_from_config() {
        assert_eq!(api_deadline(&HashMap::new()), Duration::from_secs(90));
        let config = HashMap::from([
            ("default.api.timeout.ms".to_string(), "5000".to_string()),
            ("request.timeout.ms".to_string(), "200000".to_string()),
        ]);
        assert_eq!(api_deadline(&config), Duration::from_secs(230));
        let small = HashMap::from([
            ("default.api.timeout.ms".to_string(), "0".to_string()),
            ("request.timeout.ms".to_string(), "0".to_string()),
        ]);
        assert_eq!(api_deadline(&small), Duration::from_secs(30));
    }
}
