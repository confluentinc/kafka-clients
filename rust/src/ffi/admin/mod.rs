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

//! C bindings for `org.apache.kafka.clients.admin` (CLAUDE.md §4).
//!
//! # Shape
//!
//! `kafka_admin_Admin_t` is the `Admin` trait: one invoker per method,
//! taking the interface handle first. `kafka_admin_AdminClient_create`
//! returns an owned `Admin_t` (Rust's `Box<dyn Admin>`), freed with
//! `kafka_admin_Admin_destroy`; the `MockAdminClient` constructors
//! (`kafka_admin_MockAdminClient_new`, `_with_brokers_controller` and
//! `kafka_admin_MockAdminClient_Builder_build`) return the class handle
//! [`kafka_admin_MockAdminClient_t`], freed with its own
//! `_destroy` and reached as an `Admin` through
//! `kafka_admin_MockAdminClient__as_Admin`, a borrowed view valid until the
//! class handle is destroyed and never passed to `Admin_destroy`
//! (CLAUDE.md §4 rule 3).
//!
//! # Results are Java-faithful: per-key `kafka_common_KafkaFuture_t`
//!
//! Every RPC is a plain, non-blocking function returning the Java `*Result`
//! handle (`admin-client.md` §1): the network I/O happens on the client's
//! background task and the caller awaits the `kafka_common_KafkaFuture_t`s
//! the result exposes, exactly as Java's `KafkaFuture.get()`. A result
//! exposes what Java exposes: `values()` as a `kafka_Map_t` of owned
//! futures, `all()`, and the typed refinements; each documents the element
//! type behind the future's `void *`. The futures are bound to the client's
//! runtime, so their blocking `get` drives the client from the calling
//! thread and their `get_cb` completions are queued on the client's callback
//! vector. A result handle may be destroyed before the futures taken from it
//! resolve; the futures keep what they need alive.
//!
//! # Blocking and `_cb` entry points (§4 rule 5)
//!
//! `close` and `close_with_timeout` are the only `async` methods of the Rust
//! `Admin` trait, so they are the only ones with a `_cb` twin. Their
//! completion carries no value and no error (Java's `close` is `void` and
//! throws nothing), so the `_cb_t` takes only the opaque pointer.
//! `kafka_admin_Admin__execute_callbacks` runs the queued callbacks serially
//! on the calling thread and `kafka_admin_Admin__set_callbacks_notify`
//! installs the hook fired once each time the vector goes from empty to
//! non-empty. A blocking entry point drives the runtime from the calling
//! thread with `block_on`, so it must not be called from a callback running
//! on a runtime worker; the `_cb` forms are always safe to call from there.
//!
//! # Destroy
//!
//! `_destroy` never blocks and never runs a callback (CLAUDE.md §4): it
//! releases the handle, drops the queued callbacks and `_cb` completions
//! without invoking them (each freeing what it owns), and returns. A
//! callback therefore fires at most once, and exactly once when the caller
//! closes the client and pumps `kafka_admin_Admin__execute_callbacks` until its
//! completion fired before it destroys it. `_destroy` never waits: called
//! while the notify hook runs on another thread, or on a thread inside the
//! client (inside a callback it runs, its notify hook, or any other call on
//! its handle), it fails as a type precondition and leaves the handle as it
//! was ([`ClientGate`](crate::ffi::client_gate::ClientGate)). Once it
//! returned, the hook does not run and does not start. Anything called on the handle after `_destroy` is the
//! caller's error, which cannot be detected.
//!
//! The client then finishes on its own, on its runtime, as Java's admin
//! thread goes on after its client was collected: it is closed as `close()`
//! closes it, so the calls still pending complete or time out, each within its
//! own timeout (a `close_with_timeout` already running keeps its grace
//! period), and dropped. The runtime stops by itself once that work, the tasks
//! of the `_cb` calls still running and every `kafka_common_KafkaFuture_t` of
//! the client are gone; a future keeps it running, so its blocking `get` still
//! answers (see `ffi::kafka_future`).

#![expect(non_camel_case_types)]

use crate::ffi::precondition::{self, Required, require_fn, require_ref};
use std::collections::BTreeMap;
use std::ffi::c_void;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use crate::admin::{Admin, KafkaAdminClient, MockAdminClient};
use crate::common::{Error, KafkaFuture};
use crate::ffi::callback_queue::{CallbackJob, CallbackQueue, SendPtr};
use crate::ffi::cancellation_token::{Cancellation, kafka_CancellationToken_t, register};
use crate::ffi::common::{ClientRuntime, catch_task_panic, deliver_panic_opaque, init_default_logger, take_error};
use crate::ffi::ffi_guard;
use crate::ffi::kafka_future::{
    FfiFuture, FfiValue, box_future, kafka_common_KafkaFuture_destroy, kafka_common_KafkaFuture_get,
    kafka_common_KafkaFuture_is_done, kafka_common_KafkaFuture_t, map_future, map_future_handle, map_void_future,
};
use crate::ffi::util::{
    ElementDestroy, KeyEq, box_map, box_string_keyed_map, destroy_string_element, into_c_string, kafka_List_destroy,
    kafka_List_t, kafka_Map_destroy, kafka_Map_t,
};

pub(crate) mod abort_transaction_result;
pub(crate) mod abort_transaction_spec;
pub(crate) mod admin_client;
pub(crate) mod admin_client_config;
pub(crate) mod alter_client_quotas_result;
pub(crate) mod alter_config_op;
pub(crate) mod alter_configs_result;
pub(crate) mod alter_consumer_group_offsets_result;
pub(crate) mod alter_partition_reassignments_result;
pub(crate) mod alter_replica_log_dirs_result;
pub(crate) mod alter_user_scram_credentials_result;
pub(crate) mod classic_group_description;
pub(crate) mod config;
pub(crate) mod config_entry;
pub(crate) mod consumer_group_description;
pub(crate) mod create_acls_result;
pub(crate) mod create_delegation_token_result;
pub(crate) mod create_partitions_result;
pub(crate) mod create_topics_result;
pub(crate) mod delete_acls_result;
pub(crate) mod delete_consumer_group_offsets_result;
pub(crate) mod delete_consumer_groups_result;
pub(crate) mod delete_records_result;
pub(crate) mod delete_topics_result;
pub(crate) mod deleted_records;
pub(crate) mod describe_acls_result;
pub(crate) mod describe_classic_groups_result;
pub(crate) mod describe_client_quotas_result;
pub(crate) mod describe_cluster_result;
pub(crate) mod describe_configs_result;
pub(crate) mod describe_consumer_groups_result;
pub(crate) mod describe_delegation_token_result;
pub(crate) mod describe_features_result;
pub(crate) mod describe_log_dirs_result;
pub(crate) mod describe_producers_result;
pub(crate) mod describe_replica_log_dirs_result;
pub(crate) mod describe_topics_result;
pub(crate) mod describe_transactions_result;
pub(crate) mod describe_user_scram_credentials_result;
pub(crate) mod elect_leaders_result;
pub(crate) mod endpoint_type;
pub(crate) mod expire_delegation_token_result;
pub(crate) mod feature_metadata;
pub(crate) mod feature_update;
pub(crate) mod fence_producers_result;
pub(crate) mod finalized_version_range;
pub(crate) mod group_listing;
pub(crate) mod list_config_resources_result;
pub(crate) mod list_consumer_group_offsets_result;
pub(crate) mod list_consumer_group_offsets_spec;
pub(crate) mod list_groups_result;
pub(crate) mod list_offsets_result;
pub(crate) mod list_partition_reassignments_result;
pub(crate) mod list_topics_result;
pub(crate) mod list_transactions_result;
pub(crate) mod log_dir_description;
pub(crate) mod member_assignment;
pub(crate) mod member_description;
pub(crate) mod member_to_remove;
pub(crate) mod mock_admin_client;
pub(crate) mod new_partition_reassignment;
pub(crate) mod new_partitions;
pub(crate) mod new_topic;
pub(crate) mod offset_spec;
pub(crate) mod options;
pub(crate) mod partition_reassignment;
pub(crate) mod producer_state;
pub(crate) mod records_to_delete;
pub(crate) mod remove_members_from_consumer_group_result;
pub(crate) mod renew_delegation_token_result;
pub(crate) mod replica_info;
pub(crate) mod rpc;
pub(crate) mod scram_credential_info;
pub(crate) mod scram_mechanism;
pub(crate) mod supported_version_range;
pub(crate) mod terminate_transaction_result;
pub(crate) mod topic_description;
pub(crate) mod topic_listing;
pub(crate) mod transaction_description;
pub(crate) mod transaction_listing;
pub(crate) mod transaction_state;
pub(crate) mod unregister_controller_result;
pub(crate) mod update_features_result;
pub(crate) mod user_scram_credential_alteration;
pub(crate) mod user_scram_credential_deletion;
pub(crate) mod user_scram_credential_upsertion;
pub(crate) mod user_scram_credentials_description;

/// Opaque handle to the `Admin` interface: owned when returned by
/// `kafka_admin_AdminClient_create` (freed with [`kafka_admin_Admin_destroy`]),
/// a borrowed view when obtained from `kafka_admin_MockAdminClient__as_Admin`
/// (valid until that class handle is destroyed).
#[repr(C)]
pub struct kafka_admin_Admin_t {
    _private: [u8; 0],
}

// ---------------------------------------------------------------------------
// Client state shared by the handle, its tasks and the futures it produced
// ---------------------------------------------------------------------------

/// The state a `kafka_admin_Admin_t` points at, shared through an `Arc`
/// between the class handle and every task it spawned, so a task never
/// outlives what it uses.
pub(crate) struct Client {
    admin: Arc<dyn Admin>,
    /// The runtime, kept by this state and by the client's futures: the
    /// client's own until its I/O task ended ([`ClientRuntime::retire`]).
    runtime: Arc<ClientRuntime>,
    /// Cancelled once a `KafkaAdminClient`'s I/O task ended
    /// ([`KafkaAdminClient::io_task_stopped`]); `None` for the mock, which has
    /// none.
    stopped: Option<tokio_util::sync::CancellationToken>,
    queue: Arc<CallbackQueue>,
}

impl Client {
    /// Runs `f` against the `Admin` inside the runtime's context, so an
    /// RPC that spawns is driven by the client's runtime.
    pub(crate) fn call<R>(&self, f: impl FnOnce(&dyn Admin) -> R) -> R {
        let threads = self.runtime.running();
        let _enter = threads.enter();
        f(&*self.admin)
    }

    /// The runtime and callback vector a future produced by this client is
    /// bound to.
    pub(crate) fn future_ctx(&self) -> FutureCtx {
        FutureCtx { runtime: Some(Arc::clone(&self.runtime)), queue: Some(Arc::clone(&self.queue)) }
    }

    /// Spawns `future` on the runtime the client uses now
    /// ([`ClientRuntime::spawn`]). The task holds that runtime, which
    /// therefore runs until it ends, also when the class handle is destroyed
    /// first: a close still running finishes, as Java's I/O thread does.
    fn spawn<F>(self: &Arc<Self>, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // The callback the task queues is owed from now (`CallbackQueue::outstanding`).
        let ticket = self.queue.ticket();
        drop(self.runtime.spawn(async move {
            future.await;
            drop(ticket);
        }));
    }

    /// After a close ended: moves the client to the runtime of closed
    /// clients ([`ClientRuntime::retire`]) when its I/O task has already
    /// ended, so a normal close leaves no thread of the client's own behind;
    /// a close whose join ran out of time leaves it to the watcher
    /// [`AdminClassHandle::new`] started. The mock has no I/O task: its close
    /// retires it.
    fn retire_after_close(&self) {
        if self.stopped.as_ref().is_none_or(|stopped| stopped.is_cancelled()) {
            self.runtime.retire();
        }
    }

    /// Drives `op` to completion on the calling thread.
    fn block_on<F>(&self, op: F) -> F::Output
    where
        F: Future,
    {
        self.runtime.block_on(op)
    }

    /// Runs the close `op` on the calling thread, which stops waiting when
    /// `cancellation` is cancelled, as Java's `close` stops at an interrupt of
    /// its join, logs it and returns without an exception
    /// (`KafkaAdminClient#close`): the close then finishes on a task of its
    /// own.
    fn close_blocking<F, Fut>(self: &Arc<Self>, cancellation: Cancellation, op: F)
    where
        F: FnOnce(Arc<dyn Admin>) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        if !cancellation.is_registered() {
            self.block_on(op(Arc::clone(&self.admin)));
            return self.retire_after_close();
        }
        let closed = self.spawn_close("kafka_admin_Admin_close", op(Arc::clone(&self.admin)));
        self.block_on(Self::wait_for_close(closed, &cancellation));
    }

    /// Spawns the close `close` on a task of its own; the receiver
    /// completes once it ended. A panic in it is logged as the panic of
    /// `fn_name`, the entry point.
    ///
    /// The close is first polled once on the calling thread, so that what
    /// it does before its first wait (publishing the hard-shutdown deadline,
    /// which refuses new calls) is done when this returns, as Java's `close`
    /// does it before its join: a call made after a cancelled close returned
    /// is refused.
    fn spawn_close<Fut>(self: &Arc<Self>, fn_name: &'static str, close: Fut) -> tokio::sync::oneshot::Receiver<()>
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (done, closed) = tokio::sync::oneshot::channel();
        let mut close = Box::pin(close);
        let polled = {
            let threads = self.runtime.running();
            let _runtime = threads.enter();
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                close
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                    .is_ready()
            }))
        };
        match polled {
            Ok(false) => {},
            Ok(true) => {
                self.retire_after_close();
                let _ = done.send(());
                return closed;
            },
            Err(payload) => {
                // Logged as on the task below; a close has no error to carry.
                let _ = crate::ffi::common::caught_panic_error(fn_name, payload);
                let _ = done.send(());
                return closed;
            },
        }
        // The task polls it again with its own waker, which replaces the no-op one.
        let task_client = Arc::clone(self);
        self.spawn(async move {
            // The error is already logged by `catch_task_panic`, and a close has no error to carry.
            let closed = catch_task_panic(fn_name, async {
                close.await;
                Ok(())
            })
            .await;
            if closed.is_ok() {
                task_client.retire_after_close();
            }
            let _ = done.send(());
        });
        closed
    }

    /// Waits for a close spawned by [`Self::spawn_close`], or for
    /// `cancellation`, which ends the wait: Java's interrupted join.
    async fn wait_for_close(closed: tokio::sync::oneshot::Receiver<()>, cancellation: &Cancellation) {
        tokio::select! {
            biased;
            _ = closed => {},
            () = cancellation.cancelled() => log::debug!("Interrupted while joining I/O thread"),
        }
    }

    /// Runs `op` on the runtime and then queues `cb(opaque)`, which carries
    /// no error; a cancellation of `cancellation` queues it at once, the
    /// close going on on its own, as for [`Self::close_blocking`]. A panic in
    /// `op` is logged as the panic of `fn_name`, the entry point, and
    /// `cb(opaque)` is still queued: the callback carries no error.
    fn run_cb<F, Fut>(
        self: &Arc<Self>,
        fn_name: &'static str,
        cancellation: Cancellation,
        cb: Required<kafka_admin_Admin_close_cb_t>,
        opaque: *mut c_void,
        op: F,
    ) where
        F: FnOnce(Arc<dyn Admin>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        #[cfg(test)]
        crate::ffi::common::fail_point::hit();
        let opaque = SendPtr(opaque);
        let closed = self.spawn_close(fn_name, op(Arc::clone(&self.admin)));
        let queue = Arc::clone(&self.queue);
        self.spawn(async move {
            Self::wait_for_close(closed, &cancellation).await;
            drop(cancellation);
            let cb = move || {
                // SAFETY: `cb` and `opaque` are the pair the C caller passed to the `_cb` entry point
                // (`kafka_admin_Admin_close_cb` or `kafka_admin_Admin_close_with_timeout_cb`), passed
                // on unchanged and moved into this one task, which pushes this one job, so calling `cb`
                // with `opaque` is the completion the caller is waiting for. The job is a `FnOnce`, so
                // `cb` fires exactly once.
                queue.push(Box::new(move || unsafe { cb(opaque.get()) }));
            };
            cb();
        });
    }
}

/// The class handle behind an owned `kafka_admin_Admin_t` and behind
/// `kafka_admin_MockAdminClient_t`: the shared client state, which owns the
/// runtime that drives it, and, for the mock, the concrete client its
/// inherent methods need. `#[repr(C)]` with the client first, so the
/// `kafka_admin_Admin_t` view is the handle's own address.
#[repr(C)]
pub(crate) struct AdminClassHandle {
    /// The `kafka_admin_Admin_t` view is this field's address.
    client: Arc<Client>,
    mock: Option<Arc<MockAdminClient>>,
}

impl AdminClassHandle {
    /// Builds the client with `make`, inside the context of a fresh
    /// multi-thread runtime (a `KafkaAdminClient` spawns its background
    /// task on construction), and wraps it with the runtime, which moves to
    /// the runtime of closed clients once that task ended
    /// ([`ClientRuntime::retire_runtime_when_stopped`]).
    pub(crate) fn new(make: impl FnOnce() -> Result<KafkaAdminClient, Error>) -> Result<Box<Self>, Error> {
        let runtime = Self::runtime();
        let admin = {
            let threads = runtime.running();
            let _enter = threads.enter();
            make()?
        };
        // Read before the client is type-erased: the runtime retires once the I/O task ended.
        let stopped = admin.io_task_stopped();
        runtime.retire_runtime_when_stopped(stopped.clone());
        Ok(Self::assemble(runtime, Arc::new(admin), Some(stopped), None))
    }

    /// Wraps an already built `MockAdminClient` like [`Self::new`], keeping
    /// the concrete client for the mock's inherent methods. Infallible: the
    /// mock spawns nothing, so it needs no runtime context to be built and
    /// only the wrapping is left.
    pub(crate) fn from_mock(mock: MockAdminClient) -> Box<Self> {
        let mock = Arc::new(mock);
        Self::assemble(Self::runtime(), Arc::clone(&mock) as Arc<dyn Admin>, None, Some(mock))
    }

    /// The fresh multi-thread runtime every class handle owns.
    fn runtime() -> Arc<ClientRuntime> {
        init_default_logger();
        ClientRuntime::new("kafka-admin-ffi")
    }

    fn assemble(
        runtime: Arc<ClientRuntime>,
        admin: Arc<dyn Admin>,
        stopped: Option<tokio_util::sync::CancellationToken>,
        mock: Option<Arc<MockAdminClient>>,
    ) -> Box<Self> {
        let client = Arc::new(Client { admin, runtime, stopped, queue: Arc::new(CallbackQueue::new()) });
        Box::new(Self { client, mock })
    }

    /// The `Admin` view of this handle (see the module docs).
    pub(crate) fn as_admin(&self) -> *const kafka_admin_Admin_t {
        &self.client as *const Arc<Client> as *const kafka_admin_Admin_t
    }

    /// The concrete mock, when this handle was built by [`Self::from_mock`].
    pub(crate) fn mock(&self) -> Option<&MockAdminClient> {
        self.mock.as_deref()
    }

    /// The runtime of this handle, for a test that watches it stop once the
    /// handle is destroyed.
    #[cfg(test)]
    pub(crate) fn runtime_for_test(&self) -> std::sync::Weak<crate::ffi::common::RuntimeThreads> {
        self.client.runtime.own_threads_for_test()
    }

    /// Releases the client's gate for `export`, its `_destroy`, which then
    /// calls [`Self::destroy`]: fails, leaving the handle as it was, while the
    /// calling thread is inside a call, callback or the notify hook of the
    /// client, or the notify hook runs on one of its threads
    /// ([`ClientGate::release`](crate::ffi::client_gate::ClientGate::release)).
    pub(crate) fn release(&self, export: &str) -> Result<(), Error> {
        self.client
            .queue
            .release_gate(export, crate::ffi::client_gate::handle_range(self))
    }

    /// Releases the handle without waiting and without running a callback
    /// (see the module docs, "Destroy"): the queued callbacks are dropped, as
    /// is every one queued later. A task on the client's runtime then closes
    /// the client as `close()` closes it, so the calls still pending complete
    /// or time out, and drops it; the runtime stops once that task, the tasks
    /// of the `_cb` calls still running and every future of the client are
    /// gone ([`ClientRuntime`]). A mock with no operation in flight has no
    /// work left: it is dropped before this returns.
    ///
    /// The caller released the client's gate first ([`Self::release`]).
    pub(crate) fn destroy(self) {
        let Self { mut client, mock } = self;
        debug_assert!(client.queue.gate().is_released());
        client.queue.release();
        // A mock has no background work to finish: with no operation of it in flight it is
        // dropped here, what it holds with it (Java's `MockAdminClient.close()` does nothing).
        if mock.is_some() && client.queue.outstanding() == 0 && Arc::get_mut(&mut client).is_some() {
            client.queue.mark_client_stopped();
            drop(mock);
            drop(client);
            return;
        }
        let releasing = Arc::clone(&client);
        client.runtime.spawn(async move {
            releasing.admin.close().await;
            drop(mock);
            releasing.queue.mark_client_stopped();
        });
    }
}

/// Where the guard of a `_cb` entry point delivers a caught panic: the
/// client's callbacks vector, or the calling thread when `admin` is NULL, so a
/// NULL handle still reaches `cb` once, with Java's error (see
/// [`deliver_panic_opaque`]).
///
/// # Safety
///
/// `admin` must be NULL or a live handle or view, as [`client_ref`] describes;
/// the sink holds its own `Arc` to the client, so it may outlive the call.
unsafe fn completion_sink(admin: *const kafka_admin_Admin_t) -> impl FnOnce(CallbackJob) {
    // SAFETY: Per this function's `# Safety`, a non-NULL `admin` is a live handle or view, as
    // `client_ref` requires; the reference is used only to clone the `Arc`, so the sink does not
    // borrow the handle.
    let client = (!admin.is_null()).then(|| Arc::clone(unsafe { client_ref(admin, "admin") }));
    move |job| match client {
        Some(client) => client.queue.push(job),
        None => job(),
    }
}

/// The client behind an interface handle.
///
/// # Safety
///
/// `admin` must point at a live [`AdminClassHandle`], kept alive for `'a`:
/// a handle from `kafka_admin_AdminClient_create` or a
/// `kafka_admin_MockAdminClient__as_Admin` view (the same pointer, see
/// [`AdminClassHandle::as_admin`]).
pub(crate) unsafe fn client_ref<'a>(admin: *const kafka_admin_Admin_t, param: &'static str) -> &'a Arc<Client> {
    // SAFETY: Per this function's `# Safety`, `admin` points at a live `AdminClassHandle` kept
    // alive for `'a`: the `Box<AdminClassHandle>` `kafka_admin_AdminClient_create` delivers is that
    // handle's address, and so is a `kafka_admin_MockAdminClient__as_Admin` view
    // (`AdminClassHandle::as_admin`). `AdminClassHandle` is `#[repr(C)]` with `client: Arc<Client>`
    // as its first field, so the address is that field's, and a shared reference to it is valid for
    // `'a`. Nothing takes a `&mut` to the handle while it is live: only its destroy takes it back,
    // after the handle's last use.
    unsafe { require_ref::<_, Arc<Client>>(admin, param) }
}

// ---------------------------------------------------------------------------
// Futures and results
// ---------------------------------------------------------------------------

/// The runtime and callback vector the futures handed out by a result are
/// bound to (see the module docs): a blocking `get` drives this runtime, a
/// `get_cb` completion is queued on this vector.
#[derive(Clone)]
pub(crate) struct FutureCtx {
    runtime: Option<Arc<ClientRuntime>>,
    queue: Option<Arc<CallbackQueue>>,
}

impl FutureCtx {
    /// The context of a future that belongs to no client: a result built by
    /// C through a constructor such as `kafka_admin_ListOffsetsResult_new`.
    pub(crate) fn detached() -> Self {
        Self { runtime: None, queue: None }
    }

    /// Hands an already-mapped future to C.
    pub(crate) fn boxed(&self, future: FfiFuture) -> *mut kafka_common_KafkaFuture_t {
        box_future(future, self.runtime.clone(), self.queue.clone())
    }

    /// A `KafkaFuture<Void>`: `get` delivers `NULL`.
    pub(crate) fn void_future(&self, future: &KafkaFuture<()>) -> *mut kafka_common_KafkaFuture_t {
        self.boxed(map_void_future(future))
    }

    /// A future resolving to the owned C handle `boxer` builds, freed with
    /// `destroy` (the handle type's `_destroy` as an [`ElementDestroy`]) when
    /// the last future sharing it is destroyed.
    ///
    /// # Safety
    ///
    /// The caller gives each handle `boxer` makes the guarantees
    /// [`map_future_handle`] asks of its caller (those of [`FfiValue::handle`]):
    /// `destroy` frees exactly that handle, being the destructor paired with
    /// the helper that made it (a `box_*` helper and its `_destroy`), and the
    /// handle may be freed from any thread, and read through its accessors from
    /// several threads at once. `boxer` may also return `NULL`, which is never
    /// freed.
    pub(crate) unsafe fn handle_future<T, F>(
        &self,
        future: &KafkaFuture<T>,
        boxer: F,
        destroy: ElementDestroy,
    ) -> *mut kafka_common_KafkaFuture_t
    where
        T: Clone + Send + Sync + 'static,
        F: Fn(T) -> *mut c_void + Send + Sync + 'static,
    {
        // SAFETY: Per this function's `# Safety`, each pointer `boxer` returns is null or an owned
        // handle `destroy` frees exactly, which may be freed from any thread and read from several
        // threads at once, which is what `map_future_handle` requires.
        self.boxed(unsafe { map_future_handle(future, boxer, destroy) })
    }

    /// A future resolving to a scalar, delivered boxed as a `T *`
    /// (`int32_t *`, `int64_t *`, ...) owned by the future.
    pub(crate) fn value_future<T>(&self, future: &KafkaFuture<T>) -> *mut kafka_common_KafkaFuture_t
    where
        T: Clone + Send + Sync + 'static,
    {
        self.boxed(map_future(future))
    }

    /// A future resolving to a `String`, delivered as a `char *` owned by the
    /// future.
    pub(crate) fn string_future(&self, future: &KafkaFuture<String>) -> *mut kafka_common_KafkaFuture_t {
        self.boxed(future.then_apply(|s: String| {
            // SAFETY: `into_c_string` returns an owned `char *` that `destroy_string_element`, its
            // paired destructor, frees exactly, and nothing else frees it. A C string has no
            // thread affinity: it may be freed from any thread and read from several at once.
            Ok(unsafe { FfiValue::handle(into_c_string(&s) as *mut c_void, destroy_string_element) })
        }))
    }

    /// Java's `Map<String, KafkaFuture<T>>`: an owned map of owned `char *`
    /// keys (compared by content in `kafka_Map_get`) to the owned futures
    /// `to_future` builds, sorted by key so the encoding is deterministic.
    pub(crate) fn string_keyed_future_map<'a, T, I, F>(&self, entries: I, to_future: F) -> *mut kafka_Map_t
    where
        T: Send + 'static,
        I: IntoIterator<Item = (&'a String, &'a KafkaFuture<T>)>,
        F: Fn(&FutureCtx, &KafkaFuture<T>) -> *mut kafka_common_KafkaFuture_t,
    {
        let sorted: BTreeMap<&String, &KafkaFuture<T>> = entries.into_iter().collect();
        box_string_keyed_map(
            sorted.into_iter().map(|(k, f)| (k, to_future(self, f) as *mut c_void)),
            Some(destroy_future_element),
        )
    }

    /// Java's `Map<K, KafkaFuture<T>>` for a non-string `K`: an owned map of
    /// the owned keys `key_boxer` builds (freed with `key_destroy`, compared
    /// with `key_eq` in `kafka_Map_get`) to the owned futures `to_future`
    /// builds. `entries` should already be in a deterministic order.
    pub(crate) fn keyed_future_map<'a, K, T, I, KB, F>(
        &self,
        entries: I,
        key_boxer: KB,
        key_destroy: ElementDestroy,
        key_eq: KeyEq,
        to_future: F,
    ) -> *mut kafka_Map_t
    where
        K: 'a,
        T: Send + 'static,
        I: IntoIterator<Item = (&'a K, &'a KafkaFuture<T>)>,
        KB: Fn(&K) -> *mut c_void,
        F: Fn(&FutureCtx, &KafkaFuture<T>) -> *mut kafka_common_KafkaFuture_t,
    {
        let entries = entries
            .into_iter()
            .map(|(k, f)| (key_boxer(k), to_future(self, f) as *mut c_void))
            .collect();
        box_map(entries, Some(key_destroy), Some(destroy_future_element), Some(key_eq))
    }
}

/// Frees a `kafka_common_KafkaFuture_t *` element of an owned container.
///
/// # Safety
///
/// `element` must be an owned future handle not yet destroyed.
pub(crate) unsafe fn destroy_future_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned future handle not yet
    // destroyed, which is what `kafka_common_KafkaFuture_destroy` requires.
    unsafe { kafka_common_KafkaFuture_destroy(element as *mut kafka_common_KafkaFuture_t) }
}

/// Frees a `kafka_List_t *` element of an owned container or future.
///
/// # Safety
///
/// `element` must be an owned list handle not yet destroyed.
pub(crate) unsafe fn destroy_list_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned list handle not yet destroyed,
    // which is what `kafka_List_destroy` requires.
    unsafe { kafka_List_destroy(element as *mut kafka_List_t) }
}

/// The Rust `KafkaFuture<T>` standing for a C future that is already
/// complete, for a `*Result` constructor taking a map of futures (Java's
/// `new XxxResult(Map<K, KafkaFuture<V>>)`): its outcome is copied, the value
/// through `value_of`, which receives the future's value pointer. A future
/// that is not yet complete yields one failed with the translation of
/// `IllegalArgumentException`, "The futures passed to `class` must already be
/// complete": a C future without a client can only be complete
/// (`kafka_future.rs`'s module docs), and copying a pending one would lose its
/// completion.
///
/// # Safety
///
/// `future` must be a valid future handle, alive for this call; `value_of`
/// must be sound for the value of a successful `future`, which stays borrowed
/// from it for the call.
pub(crate) unsafe fn resolved_future<T: Clone + Send + Sync + 'static>(
    future: *const kafka_common_KafkaFuture_t,
    class: &str,
    value_of: impl FnOnce(*mut c_void) -> T,
) -> KafkaFuture<T> {
    // SAFETY: Per this function's `# Safety`, `future` is a valid future handle, as
    // `kafka_common_KafkaFuture_is_done` requires; the borrow lasts for this call.
    if unsafe { kafka_common_KafkaFuture_is_done(future) } == 0 {
        return KafkaFuture::completed_future(Err(Error::local_illegal_argument(format!(
            "The futures passed to {class} must already be complete"
        ))));
    }
    let mut error = std::ptr::null_mut();
    // SAFETY: Per this function's `# Safety`, `future` is a valid future handle, and `&mut error`
    // points at a local null, so it is a valid slot, as `kafka_common_KafkaFuture_get` requires.
    let value = unsafe { kafka_common_KafkaFuture_get(future, std::ptr::null(), &mut error) };
    // SAFETY: `error` is null or the owned error handle `kafka_common_KafkaFuture_get` just
    // returned, not yet destroyed, as `take_error` requires; nothing uses it afterwards.
    let result = match unsafe { take_error(error) } {
        Some(error) => Err(error),
        None => Ok(value_of(value)),
    };
    KafkaFuture::completed_future(result)
}

/// Frees a `kafka_Map_t *` element of an owned container or future.
///
/// # Safety
///
/// `element` must be an owned map handle not yet destroyed.
pub(crate) unsafe fn destroy_map_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned map handle not yet destroyed,
    // which is what `kafka_Map_destroy` requires.
    unsafe { kafka_Map_destroy(element as *mut kafka_Map_t) }
}

/// What a `kafka_admin_<Rpc>Result_t` handle points at: the Rust result and
/// the context its futures are bound to.
pub(crate) struct ResultHandle<R> {
    pub(crate) result: R,
    pub(crate) ctx: FutureCtx,
}

/// Hands `result` to C as an owned `P` handle (`kafka_admin_<Rpc>Result_t`).
pub(crate) fn box_result<R, P>(result: R, ctx: &FutureCtx) -> *mut P {
    Box::into_raw(Box::new(ResultHandle { result, ctx: ctx.clone() })) as *mut P
}

/// The result behind a handle built by [`box_result`].
///
/// # Safety
///
/// `handle` must be a live handle built by `box_result::<R, P>`, kept alive
/// for `'a`.
pub(crate) unsafe fn result_ref<'a, R, P>(handle: *const P, param: &'static str) -> &'a ResultHandle<R> {
    // SAFETY: Per this function's `# Safety`, `handle` is a live handle built by
    // `box_result::<R, P>`, i.e. the `Box::into_raw` of a `Box<ResultHandle<R>>`, kept alive for
    // `'a`, so the shared reference is to a live `ResultHandle<R>`. Nothing mutates a result handle
    // after `box_result`.
    unsafe { require_ref::<_, ResultHandle<R>>(handle, param) }
}

/// Frees a handle built by [`box_result`]; `NULL` is a no-op.
///
/// # Safety
///
/// `handle` must be `NULL` or a handle built by `box_result::<R, P>` and not
/// yet destroyed, that no other call uses at the same time; it is not used
/// afterwards.
pub(crate) unsafe fn destroy_result<R, P>(handle: *mut P) {
    if !handle.is_null() {
        // SAFETY: `handle` is non-null (checked above) and, per this function's `# Safety`, a
        // handle built by `box_result::<R, P>` and not yet destroyed, i.e. the `Box::into_raw` of a
        // `Box<ResultHandle<R>>`, so `from_raw` reclaims that allocation, once. No other call uses
        // it meanwhile or afterwards, so no reference from `result_ref` outlives the drop.
        drop(unsafe { Box::from_raw(handle as *mut ResultHandle<R>) });
    }
}

// ---------------------------------------------------------------------------
// Callback typedefs
// ---------------------------------------------------------------------------

/// Completion of `close`: Java's `close()` is `void` and throws nothing, so
/// the callback carries only the opaque pointer.
pub type kafka_admin_Admin_close_cb_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;
/// Completion of `close(Duration)`: Java's `close(Duration)` is `void` and
/// throws nothing, so the callback carries only the opaque pointer.
pub type kafka_admin_Admin_close_with_timeout_cb_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;

/// The hook fired once each time the callback vector goes from empty to
/// non-empty, from a Rust task: it may only schedule a later
/// [`kafka_admin_Admin__execute_callbacks`], never run callbacks.
pub type kafka_admin_Admin_callbacks_notify_fn_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;

// ---------------------------------------------------------------------------
// Close
// ---------------------------------------------------------------------------

/// `Admin.close()`, blocking: waits for the background task to finish its
/// in-flight work (`Long.MAX_VALUE` milliseconds, as Java). A cancelled
/// `cancellation_token` stops the wait, as an interrupt stops Java's: this
/// function returns without an error, and the close finishes in the
/// background.
///
/// # Safety
///
/// `self_` must be a live handle or view.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Admin_close(
    self_: *const kafka_admin_Admin_t,
    cancellation_token: *const kafka_CancellationToken_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle or view, as `client_ref`
    // requires; the reference is used only during this call.
    let client = unsafe { client_ref(self_, "self_") };
    client.close_blocking(cancellation, |admin| async move { admin.close().await });
}

/// `Admin.close()`, completion queued.
///
/// # Parameters
///
/// - `cb` - the completion, receiving only `opaque`; queued for `kafka_admin_Admin__execute_callbacks`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// None: Java's `close()` throws nothing and `cb` receives no error. A panic caught at the boundary
/// is logged and `cb` still fires.
/// A cancelled `cancellation_token` queues `cb` at once, still without an error, the close
/// finishing in the background.
///
/// # Safety
///
/// `self_` must be a live handle or view.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle or view, as
    // `completion_sink` requires. The guard runs this only when the body did not return. The body
    // hands `cb` over only as the last step of `Client::run_cb`, to the task `Client::spawn`
    // registers, after which nothing can panic. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_opaque` requires.
    unsafe { deliver_panic_opaque(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Admin_close_cb(
    self_: *const kafka_admin_Admin_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_admin_Admin_close_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle or view, as `client_ref`
    // requires; the reference is used only during this call, the task getting its own `Arc`s.
    unsafe { client_ref(self_, "self_") }.run_cb(
        "kafka_admin_Admin_close_cb",
        cancellation,
        cb,
        opaque,
        |admin| async move { admin.close().await },
    );
}

/// Close the Admin client and release all associated resources.
///
/// The close operation has a grace period during which current operations will be allowed to
/// complete, specified by the given duration. New operations will not be accepted during the grace
/// period. Once the grace period is over, all operations that have not yet been completed will be
/// aborted with a `kafka_common_Error_is_timeout_error` error.
///
/// # Parameters
///
/// - `timeout` - The time to use for the wait time, in milliseconds.
///
/// # Translation notes
///
/// A cancelled `cancellation_token` stops the wait without an error; the close goes on.
/// A negative `timeout` is clamped to `0`: close without waiting for in-flight work.
///
/// # Safety
///
/// `self_` must be a live handle or view.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Admin_close_with_timeout(
    self_: *const kafka_admin_Admin_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle or view, as `client_ref`
    // requires; the reference is used only during this call.
    let client = unsafe { client_ref(self_, "self_") };
    let timeout = close_timeout(timeout);
    client.close_blocking(
        cancellation,
        move |admin| async move { admin.close_with_timeout(timeout).await },
    );
}

/// `Admin.close(Duration timeout)`, completion queued; `timeout` as in
/// `kafka_admin_Admin_close_with_timeout`.
///
/// # Parameters
///
/// - `timeout` - The time to use for the wait time, in milliseconds.
/// - `cb` - the completion, receiving only `opaque`; queued for `kafka_admin_Admin__execute_callbacks`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// None: Java's `close(Duration)` throws nothing and `cb` receives no error. A panic caught at the
/// boundary is logged and `cb` still fires.
/// A cancelled `cancellation_token` queues `cb` at once, still without an error, the close
/// finishing in the background.
///
/// # Safety
///
/// `self_` must be a live handle or view.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle or view, as
    // `completion_sink` requires. The guard runs this only when the body did not return. The body
    // hands `cb` over only as the last step of `Client::run_cb`, to the task `Client::spawn`
    // registers, after which nothing can panic. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_opaque` requires.
    unsafe { deliver_panic_opaque(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Admin_close_with_timeout_cb(
    self_: *const kafka_admin_Admin_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_admin_Admin_close_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    let timeout = close_timeout(timeout);
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle or view, as `client_ref`
    // requires; the reference is used only during this call, the task getting its own `Arc`s.
    unsafe { client_ref(self_, "self_") }.run_cb(
        "kafka_admin_Admin_close_with_timeout_cb",
        cancellation,
        cb,
        opaque,
        move |admin| async move { admin.close_with_timeout(timeout).await },
    );
}

fn close_timeout(timeout: i64) -> Duration {
    Duration::from_millis(u64::try_from(timeout).unwrap_or(0))
}

// ---------------------------------------------------------------------------
// Callback pump
// ---------------------------------------------------------------------------

/// Runs the queued callbacks serially on the calling thread.
///
/// # Returns
///
/// How many callbacks ran.
///
/// # Safety
///
/// `self_` must be a live handle or view.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Admin__execute_callbacks(self_: *const kafka_admin_Admin_t) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle or view, as `client_ref`
    // requires, alive for this call: a callback of the drain cannot destroy it (the client gate
    // refuses a `_destroy` inside a call on the client).
    unsafe { client_ref(self_, "self_") }.queue.execute()
}

/// Installs the hook fired once each time the callback vector goes from
/// empty to non-empty (see [`kafka_admin_Admin_callbacks_notify_fn_t`]).
///
/// # Parameters
///
/// - `notify` - the hook
/// - `opaque` - passed to `notify`
///
/// # Safety
///
/// `self_` must be a live handle or view; `opaque` stays valid while the
/// hook is installed and until a call of it in flight returns: a later call
/// of this function does not wait for one.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Admin__set_callbacks_notify(
    self_: *const kafka_admin_Admin_t,
    notify: kafka_admin_Admin_callbacks_notify_fn_t,
    opaque: *mut c_void,
) {
    let notify = require_fn(notify, "notify");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle or view, as `client_ref`
    // requires; the reference is used only during this call. `opaque` stays valid while the hook is
    // installed and until a call in flight returns, as the doc requires.
    unsafe { client_ref(self_, "self_") }.queue.set_notify(Some(notify), opaque);
}

// ---------------------------------------------------------------------------
// Destroy
// ---------------------------------------------------------------------------

/// Frees an `Admin_t` returned by `kafka_admin_AdminClient_create`; `NULL` is a
/// no-op. Never pass a view obtained from an `__as_Admin` function: that class
/// handle has its own `_destroy`.
///
/// It never blocks and never runs a callback: what the client has not called
/// yet never fires (the header preamble, on `_destroy`). Nothing may be
/// called on the handle afterwards. The client then
/// finishes by itself: it is closed as `close()` closes it, so the calls
/// still pending complete or time out; the futures handed out stay valid (see
/// the module docs, "Destroy").
///
/// # Panics
///
/// - `LocalIllegalStateError` if the calling thread is inside a call on the same client: a callback
///   or another function of the caller that the client runs on that thread, or any other function
///   called on its handle; or if one of the caller's functions runs on one of the client's threads
///   (the header preamble lists them). `_destroy` does not wait, and the handle
///   stays valid, to be destroyed once that call or function returned. Once `_destroy` returned,
///   none of the caller's functions runs on a client thread and none starts.
/// - `LocalIllegalStateError`, from the `_err` twin only, while the client still owes callbacks of
///   its callback queue (the bindings header's preamble, on `_destroy_err`): the handle stays
///   valid, to be destroyed once they ran. `_destroy` itself drops them.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned handle from
/// `kafka_admin_AdminClient_create` not yet destroyed, that no call on another
/// thread uses at the same time (one on the calling thread makes the destroy
/// fail, see `# Panics`); it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Admin_destroy(self_: *mut kafka_admin_Admin_t) {
    if !self_.is_null() {
        // SAFETY: Per this function's `# Safety`, `self_` (non-null, checked above) is an owned
        // handle not yet destroyed, i.e. the `Box<AdminClassHandle>`
        // `kafka_admin_AdminClient_create` delivered, that no call on another thread uses at the
        // same time (the release below refuses one on the calling thread), so taking it back frees
        // it exactly once, through `destroy`.
        // `self_` is not used afterwards, as the doc requires.
        let handle = unsafe { Box::from_raw(self_ as *mut AdminClassHandle) };
        if let Err(error) = handle.release("kafka_admin_Admin_destroy") {
            // The calling thread is inside a call, callback or C function of the
            // client, or a C function of the caller's runs on one of the client's
            // threads: a type precondition, reported without waiting; the handle
            // stays valid.
            let _ = Box::into_raw(handle);
            precondition::fail(error);
        }
        handle.destroy();
    }
}

#[cfg(test)]
mod tests {
    /// A NULL `self_` still fires `cb` once, on the calling thread: Java's `close()` throws
    /// nothing, so `cb` gets only `opaque` back (see `completion_sink`).
    #[test]
    fn test_null_self_fires_close_cb_once() {
        use crate::ffi::precondition::{Delivered, record_opaque_delivery};
        let delivered = Delivered::default();
        // SAFETY: Test code: a NULL handle, the recorder and a live `Delivered`.
        unsafe {
            kafka_admin_Admin_close_cb(
                std::ptr::null(),
                std::ptr::null(),
                Some(record_opaque_delivery),
                &delivered as *const Delivered as *mut c_void,
            )
        };
        assert_eq!(*delivered.lock().unwrap(), vec![None]);
    }

    use super::*;
    use crate::ffi::admin::admin_client::kafka_admin_AdminClient_create;
    use crate::ffi::admin::admin_client_config::{
        kafka_admin_AdminClientConfig_destroy, kafka_admin_AdminClientConfig_new,
    };
    use crate::ffi::admin::list_topics_result::{
        kafka_admin_ListTopicsResult_destroy, kafka_admin_ListTopicsResult_names,
    };
    use crate::ffi::admin::mock_admin_client::{
        kafka_admin_MockAdminClient__as_Admin, kafka_admin_MockAdminClient_Builder_build,
        kafka_admin_MockAdminClient_Builder_destroy, kafka_admin_MockAdminClient_Builder_set_using_raft_controller,
        kafka_admin_MockAdminClient_create, kafka_admin_MockAdminClient_destroy, kafka_admin_MockAdminClient_t,
    };
    use crate::ffi::admin::options::unregister_controller_options::{
        kafka_admin_UnregisterControllerOptions_destroy, kafka_admin_UnregisterControllerOptions_new,
        kafka_admin_UnregisterControllerOptions_set_timeout_ms, kafka_admin_UnregisterControllerOptions_timeout_ms,
    };
    use crate::ffi::admin::rpc::kafka_admin_Admin_list_topics;
    use crate::ffi::admin::rpc::{
        kafka_admin_Admin_unregister_controller, kafka_admin_Admin_unregister_controller_with_options,
    };
    use crate::ffi::admin::unregister_controller_result::{
        kafka_admin_UnregisterControllerResult_all, kafka_admin_UnregisterControllerResult_destroy,
    };
    use crate::ffi::common::fail_point;
    use crate::ffi::common::panic_probe::{Probe, on_opaque};
    use crate::ffi::common::{kafka_common_Error_destroy, kafka_common_Error_message, kafka_common_Error_t};
    use crate::ffi::error_predicates::kafka_common_Error_is_unsupported_version_error;
    use crate::ffi::error_predicates::{
        kafka_common_Error_is_local_illegal_state_error, kafka_common_Error_is_timeout_error,
    };
    use crate::ffi::kafka_future::{
        kafka_common_KafkaFuture_destroy, kafka_common_KafkaFuture_get, kafka_common_KafkaFuture_get_cb,
    };
    use crate::ffi::util::{kafka_Map_destroy, kafka_Map_new, kafka_Map_put};
    use std::sync::Mutex;

    /// A one-broker mock, built as a C caller builds one: `create()`, then
    /// `Builder_build`, then the builder freed.
    ///
    /// # Safety
    ///
    /// `err` must point at `NULL`.
    unsafe fn built_mock(err: &mut *mut kafka_common_Error_t) -> *mut kafka_admin_MockAdminClient_t {
        // SAFETY: Per this function's `# Safety`, `err` points at null.
        unsafe { built_mock_with_raft_controller(false, err) }
    }

    /// [`built_mock`] with `Builder.usingRaftController(using_raft_controller)`.
    ///
    /// # Safety
    ///
    /// `err` must point at `NULL`.
    unsafe fn built_mock_with_raft_controller(
        using_raft_controller: bool,
        err: &mut *mut kafka_common_Error_t,
    ) -> *mut kafka_admin_MockAdminClient_t {
        let builder = kafka_admin_MockAdminClient_create();
        // SAFETY: Test code: `builder` is the live handle `create` just returned and `err` points at
        // null, per this function's `# Safety`; the builder is freed once, after its last use.
        unsafe {
            kafka_admin_MockAdminClient_Builder_set_using_raft_controller(builder, i8::from(using_raft_controller));
            let mock = kafka_admin_MockAdminClient_Builder_build(builder, err);
            kafka_admin_MockAdminClient_Builder_destroy(builder);
            mock
        }
    }

    /// A `close` `_cb` whose body panics before handing its completion over
    /// still fires `cb` once, queued: the callback carries no error, so the
    /// caller gets its `opaque` back and the panic is only logged.
    #[test]
    fn a_panicking_close_cb_queues_its_completion_once() {
        // SAFETY: `err` is a valid slot pointing at null; the mock is live until it is
        // destroyed below.
        unsafe {
            let mut err = std::ptr::null_mut();
            let mock = built_mock(&mut err);
            assert!(err.is_null());
            let admin = kafka_admin_MockAdminClient__as_Admin(mock);

            let close = Probe::default();
            fail_point::arm();
            kafka_admin_Admin_close_cb(admin, std::ptr::null(), Some(on_opaque), close.as_opaque());
            let close_with_timeout = Probe::default();
            fail_point::arm();
            kafka_admin_Admin_close_with_timeout_cb(
                admin,
                0,
                std::ptr::null(),
                Some(on_opaque),
                close_with_timeout.as_opaque(),
            );

            assert!(close.fired().is_empty(), "queued, not fired");
            assert!(close_with_timeout.fired().is_empty(), "queued, not fired");
            assert_eq!(kafka_admin_Admin__execute_callbacks(admin), 2);
            std::thread::sleep(Duration::from_millis(20));
            assert_eq!(kafka_admin_Admin__execute_callbacks(admin), 0);
            assert_eq!(close.fired(), ["<no error>"]);
            assert_eq!(close_with_timeout.fired(), ["<no error>"]);
            kafka_admin_MockAdminClient_destroy(mock);
        }
    }

    /// `MockAdminClient.unregisterController` (KAFKA-20395) through C: without a
    /// Raft controller quorum the future fails with Java's
    /// `UnsupportedVersionException("")`; `Builder.usingRaftController(true)`
    /// makes it succeed, through the options form too.
    #[test]
    fn unregister_controller_follows_the_mock_raft_controller_setting() {
        // SAFETY: Test code: `err` is a valid slot pointing at null before each call that takes
        // it; each mock is live until it is destroyed, and `admin` is its view; every result,
        // future, options and error handle is owned and destroyed once, after its last use.
        unsafe {
            let mut err = std::ptr::null_mut();
            let mock = built_mock(&mut err);
            assert!(err.is_null());
            let admin = kafka_admin_MockAdminClient__as_Admin(mock);

            let result = kafka_admin_Admin_unregister_controller(admin, 0);
            let all = kafka_admin_UnregisterControllerResult_all(result);
            assert!(kafka_common_KafkaFuture_get(all, std::ptr::null(), &mut err).is_null());
            assert_eq!(kafka_common_Error_is_unsupported_version_error(err), 1);
            assert_eq!(std::ffi::CStr::from_ptr(kafka_common_Error_message(err)).to_str(), Ok(""));
            kafka_common_Error_destroy(err);
            err = std::ptr::null_mut();
            kafka_common_KafkaFuture_destroy(all);
            kafka_admin_UnregisterControllerResult_destroy(result);
            kafka_admin_MockAdminClient_destroy(mock);

            let mock = built_mock_with_raft_controller(true, &mut err);
            assert!(err.is_null());
            let admin = kafka_admin_MockAdminClient__as_Admin(mock);
            let options = kafka_admin_UnregisterControllerOptions_new();
            assert_eq!(kafka_admin_UnregisterControllerOptions_timeout_ms(options), -1);
            kafka_admin_UnregisterControllerOptions_set_timeout_ms(options, 1000);
            assert_eq!(kafka_admin_UnregisterControllerOptions_timeout_ms(options), 1000);
            let result = kafka_admin_Admin_unregister_controller_with_options(admin, 0, options);
            kafka_admin_UnregisterControllerOptions_destroy(options);
            let all = kafka_admin_UnregisterControllerResult_all(result);
            assert!(kafka_common_KafkaFuture_get(all, std::ptr::null(), &mut err).is_null());
            assert!(err.is_null());
            kafka_common_KafkaFuture_destroy(all);
            kafka_admin_UnregisterControllerResult_destroy(result);
            kafka_admin_UnregisterControllerOptions_destroy(std::ptr::null_mut());
            kafka_admin_UnregisterControllerResult_destroy(std::ptr::null_mut());
            kafka_admin_MockAdminClient_destroy(mock);
        }
    }

    /// What a `get_cb` completion fired with: `(is_timeout_error,
    /// is_local_illegal_state_error, message)`, or `None` for a value.
    type Fired = Mutex<Vec<Option<(i8, i8, String)>>>;

    unsafe extern "C" fn record_completion(value: *mut c_void, error: *mut kafka_common_Error_t, opaque: *mut c_void) {
        // SAFETY: Test code: `opaque` is the `Fired` the test keeps alive until the completion
        // fired; a completion owns the error handle it receives.
        unsafe {
            let fired = &*(opaque as *const Fired);
            if error.is_null() {
                assert!(!value.is_null());
                fired.lock().unwrap().push(None);
            } else {
                assert!(value.is_null());
                let message = std::ffi::CStr::from_ptr(kafka_common_Error_message(error))
                    .to_string_lossy()
                    .into_owned();
                fired.lock().unwrap().push(Some((
                    kafka_common_Error_is_timeout_error(error),
                    kafka_common_Error_is_local_illegal_state_error(error),
                    message,
                )));
                kafka_common_Error_destroy(error);
            }
        }
    }

    /// Destroying an admin whose broker is unreachable, with a `listTopics`
    /// still waiting, returns at once: what it leaves running closes the
    /// client as `close()` does, so the call fails once its timeout
    /// (`default.api.timeout.ms`) elapses, which a blocking `get` in another
    /// thread sees, while the `get_cb` waiting on it is dropped, never fired.
    /// The runtime stops once the future is destroyed.
    #[test]
    fn destroy_returns_at_once_and_the_pending_rpc_times_out() {
        use crate::ffi::common::release_probe::wait_stopped;
        // SAFETY: Test code: every map, config, admin, result and future handle is live until it
        // is destroyed once below; `err` is a valid slot pointing at null; `fired` outlives the
        // client's runtime.
        unsafe {
            let props = kafka_Map_new();
            for (key, value) in [
                (c"bootstrap.servers", c"127.0.0.1:1"),
                (c"default.api.timeout.ms", c"1500"),
                (c"request.timeout.ms", c"1000"),
            ] {
                kafka_Map_put(props, key.as_ptr() as *mut c_void, value.as_ptr() as *mut c_void);
            }
            let mut err = std::ptr::null_mut();
            let config = kafka_admin_AdminClientConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            let admin = kafka_admin_AdminClient_create(config, &mut err);
            assert!(err.is_null());
            kafka_admin_AdminClientConfig_destroy(config);
            let stopped = (*(admin as *const AdminClassHandle)).runtime_for_test();

            let result = kafka_admin_Admin_list_topics(admin);
            let names = kafka_admin_ListTopicsResult_names(result);
            let fired = Fired::default();
            kafka_common_KafkaFuture_get_cb(
                names,
                std::ptr::null(),
                Some(record_completion),
                &fired as *const Fired as *mut c_void,
            );
            let blocking = names as usize;
            let getter = std::thread::spawn(move || {
                let mut err = std::ptr::null_mut();
                let value = kafka_common_KafkaFuture_get(
                    blocking as *const kafka_common_KafkaFuture_t,
                    std::ptr::null(),
                    &mut err,
                );
                assert!(value.is_null());
                let timeout = kafka_common_Error_is_timeout_error(err);
                kafka_common_Error_destroy(err);
                timeout
            });
            // Let the call reach the pending list.
            std::thread::sleep(Duration::from_millis(300));

            let started = std::time::Instant::now();
            kafka_admin_Admin_destroy(admin);
            assert!(
                started.elapsed() < Duration::from_secs(1),
                "destroy took {:?}",
                started.elapsed()
            );
            assert_eq!(getter.join().unwrap(), 1, "the call timed out");
            assert!(fired.lock().unwrap().is_empty(), "no callback fires after the destroy");
            kafka_common_KafkaFuture_destroy(names);
            kafka_admin_ListTopicsResult_destroy(result);
            wait_stopped(stopped);
        }
    }

    /// A `close_with_timeout_cb` still running when `_destroy` is called
    /// keeps its grace period: the destroy returns at once, the close goes on
    /// in the background, giving the call still pending the whole timeout,
    /// and its completion is dropped, never fired; the runtime stops after it.
    #[test]
    fn destroy_lets_a_running_close_with_timeout_cb_keep_its_grace_period() {
        use crate::ffi::common::release_probe::wait_stopped;
        // SAFETY: Test code: every map, config, admin and result handle is live until it is
        // destroyed once below; `err` is a valid slot pointing at null; `close` outlives the
        // client's runtime.
        unsafe {
            let props = kafka_Map_new();
            let (bootstrap, address) = (c"bootstrap.servers", c"127.0.0.1:1");
            kafka_Map_put(props, bootstrap.as_ptr() as *mut c_void, address.as_ptr() as *mut c_void);
            let mut err = std::ptr::null_mut();
            let config = kafka_admin_AdminClientConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            let admin = kafka_admin_AdminClient_create(config, &mut err);
            assert!(err.is_null());
            kafka_admin_AdminClientConfig_destroy(config);
            let stopped = (*(admin as *const AdminClassHandle)).runtime_for_test();

            let result = kafka_admin_Admin_list_topics(admin);
            let close = Probe::default();
            let started = std::time::Instant::now();
            kafka_admin_Admin_close_with_timeout_cb(admin, 1500, std::ptr::null(), Some(on_opaque), close.as_opaque());
            kafka_admin_Admin_destroy(admin);
            assert!(
                started.elapsed() < Duration::from_secs(1),
                "destroy took {:?}",
                started.elapsed()
            );
            kafka_admin_ListTopicsResult_destroy(result);
            wait_stopped(stopped);
            let elapsed = started.elapsed();
            assert!(elapsed >= Duration::from_millis(1400), "the close was cut short: {elapsed:?}");
            assert!(close.fired().is_empty(), "no callback fires after the destroy");
        }
    }

    /// A destroy inside a tokio runtime returns at once and fires nothing: the
    /// queued `close_cb` completion is dropped, and the runtime stops once the
    /// client closed.
    #[test]
    fn destroy_inside_a_tokio_runtime_returns_at_once_and_fires_nothing() {
        use crate::ffi::common::release_probe::{Fired, on_fired_opaque, wait_stopped};
        let fired = Fired::default();
        // SAFETY: Test code: `err` is a valid slot pointing at null; the mock is live until it is
        // destroyed, once, inside the runtime; `fired` outlives the client's runtime.
        let stopped = unsafe {
            let mut err = std::ptr::null_mut();
            let mock = built_mock(&mut err);
            assert!(err.is_null());
            kafka_admin_Admin_close_cb(
                kafka_admin_MockAdminClient__as_Admin(mock),
                std::ptr::null(),
                Some(on_fired_opaque),
                fired.as_opaque(),
            );
            let stopped = (*(mock as *const AdminClassHandle)).runtime_for_test();
            let mock = mock as usize;
            let runtime = tokio::runtime::Runtime::new().expect("runtime");
            runtime.block_on(async move { kafka_admin_MockAdminClient_destroy(mock as *mut _) });
            stopped
        };
        wait_stopped(stopped);
        assert_eq!(fired.count(), 0, "no callback runs after the destroy");
    }

    /// A `get_cb` completion that destroys its own mock, recording what the
    /// destroy reported.
    struct DestroyingCompletion {
        mock: std::sync::atomic::AtomicUsize,
        fired: std::sync::atomic::AtomicUsize,
        /// The destroy's error message, empty for a destroy that went through.
        refusal: Mutex<Option<String>>,
    }

    unsafe extern "C" fn destroying_completion(
        _value: *mut c_void,
        error: *mut kafka_common_Error_t,
        opaque: *mut c_void,
    ) {
        use crate::ffi::admin::mock_admin_client::kafka_admin_MockAdminClient_destroy_err;
        use std::sync::atomic::Ordering;
        // SAFETY: Test code: `opaque` is the `DestroyingCompletion` the test keeps alive until the
        // client's runtime stopped; the mock is live; the completion owns `error`, and it and the
        // destroy's error are freed once.
        unsafe {
            assert!(error.is_null(), "the source future succeeded");
            let state = &*(opaque as *const DestroyingCompletion);
            state.fired.fetch_add(1, Ordering::SeqCst);
            let mut err = std::ptr::null_mut();
            kafka_admin_MockAdminClient_destroy_err(
                state.mock.load(Ordering::SeqCst) as *mut kafka_admin_MockAdminClient_t,
                &mut err,
            );
            let message = if err.is_null() {
                String::new()
            } else {
                assert_eq!(kafka_common_Error_is_local_illegal_state_error(err), 1);
                let message = std::ffi::CStr::from_ptr(kafka_common_Error_message(err))
                    .to_string_lossy()
                    .into_owned();
                kafka_common_Error_destroy(err);
                message
            };
            *state.refusal.lock().unwrap() = Some(message);
        }
    }

    /// A `then_apply` function passing its argument through.
    unsafe extern "C" fn pass_through(
        _self: *mut c_void,
        a: *const c_void,
        _out_err: *mut *mut kafka_common_Error_t,
    ) -> *mut c_void {
        a as *mut c_void
    }

    /// A callback that a blocking `kafka_common_KafkaFuture_get` of a future
    /// `then_apply` derived from an admin future runs on the calling thread
    /// (here the `get_cb` completion queued on the source) may not destroy its client: no
    /// call on the client is on the thread (the get's `self_` is the future),
    /// so only the callback the queue runs refuses it. The get returns its
    /// value with the handle still valid, and the client is destroyed once the
    /// get returned.
    #[test]
    fn a_callback_run_by_a_get_may_not_destroy_its_admin_client() {
        use crate::ffi::admin::mock_admin_client::kafka_admin_MockAdminClient_destroy_err;
        use crate::ffi::common::release_probe::wait_stopped;
        use crate::ffi::kafka_future::{
            kafka_common_KafkaFuture_BaseFunction_new, kafka_common_KafkaFuture_then_apply,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        // SAFETY: Test code: `err` is a valid slot pointing at null before each call that takes it;
        // the mock is live until its last destroy, and `admin` is its view; every result, future
        // and function handle is owned and destroyed or consumed once; `state` outlives the
        // client's runtime.
        unsafe {
            let mut err = std::ptr::null_mut();
            let mock = built_mock(&mut err);
            assert!(err.is_null());
            let admin = kafka_admin_MockAdminClient__as_Admin(mock);
            let stopped = (*(mock as *const AdminClassHandle)).runtime_for_test();
            let result = kafka_admin_Admin_list_topics(admin);
            let names = kafka_admin_ListTopicsResult_names(result);
            let function = kafka_common_KafkaFuture_BaseFunction_new(std::ptr::null_mut(), Some(pass_through));
            let derived = kafka_common_KafkaFuture_then_apply(names, function);
            let state = DestroyingCompletion {
                mock: AtomicUsize::new(mock as usize),
                fired: AtomicUsize::new(0),
                refusal: Mutex::new(None),
            };
            kafka_common_KafkaFuture_get_cb(
                names,
                std::ptr::null(),
                Some(destroying_completion),
                &state as *const DestroyingCompletion as *mut c_void,
            );
            // The completion is queued from a Rust task.
            let queue = &client_ref(admin, "admin").queue;
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while queue.is_empty() {
                assert!(std::time::Instant::now() < deadline, "the completion was queued");
                std::thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(state.fired.load(Ordering::SeqCst), 0, "queued, not fired");

            let value = kafka_common_KafkaFuture_get(derived, std::ptr::null(), &mut err);
            assert!(err.is_null(), "the get returns its value");
            assert!(!value.is_null());
            assert_eq!(state.fired.load(Ordering::SeqCst), 1, "the get ran the completion");
            assert_eq!(
                state.refusal.lock().unwrap().clone().expect("the completion tried the destroy"),
                "kafka_admin_MockAdminClient_destroy called from inside one of the client's callbacks: a client \
                 may not be destroyed from inside one of its own calls, callbacks or functions: destroy it once \
                 that call returned"
            );
            // The handle stays valid.
            assert_eq!(kafka_admin_Admin__execute_callbacks(admin), 0);
            kafka_common_KafkaFuture_destroy(derived);
            kafka_common_KafkaFuture_destroy(names);
            kafka_admin_ListTopicsResult_destroy(result);
            kafka_admin_MockAdminClient_destroy_err(mock, &mut err);
            assert!(err.is_null(), "destroyed once the get returned");
            wait_stopped(stopped);
        }
    }

    /// `resolved_future` copies a complete C future's outcome, value or error,
    /// and stands a pending one as Java's `IllegalArgumentException`: the
    /// `*Result` constructors that take a map of futures rely on it.
    #[test]
    fn resolved_future_copies_a_complete_outcome_and_rejects_a_pending_one() {
        use crate::common::internals::KafkaFutureImpl;
        use crate::ffi::kafka_future::{box_future, map_future};
        let value = box_future(map_future(&KafkaFuture::completed_future(Ok(7i64))), None, None);
        let failed = box_future(
            map_future(&KafkaFuture::<i64>::completed_future(Err(Error::local_illegal_state("broken")))),
            None,
            None,
        );
        let pending_impl = KafkaFutureImpl::<i64>::new();
        let pending = box_future(map_future(&pending_impl.future()), None, None);
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("runtime");
        // SAFETY: Test code: each handle is a fresh `box_future` handle, alive until it is destroyed
        // once below; a successful one's value is the boxed `i64` `map_future` delivers, read while
        // its handle is alive.
        unsafe {
            let copied = resolved_future(value, "TestResult", |v| *(v as *const i64));
            assert_eq!(runtime.block_on(copied.get()).expect("copied value"), 7);
            let copied = resolved_future(failed, "TestResult", |v| *(v as *const i64));
            let err = runtime.block_on(copied.get()).unwrap_err();
            assert!(err.is_local_illegal_state_error());
            assert_eq!(err.message(), "broken");
            let copied = resolved_future(pending, "TestResult", |v| *(v as *const i64));
            let err = runtime.block_on(copied.get()).unwrap_err();
            assert!(err.is_local_illegal_argument_error());
            assert_eq!(err.message(), "The futures passed to TestResult must already be complete");
            kafka_common_KafkaFuture_destroy(value);
            kafka_common_KafkaFuture_destroy(failed);
            kafka_common_KafkaFuture_destroy(pending);
        }
    }

    /// A new admin client whose broker is unreachable, with a `listTopics`
    /// still waiting, so a close waits out its grace period.
    ///
    /// # Safety
    ///
    /// Test code: the caller destroys the returned handles once.
    unsafe fn admin_with_a_pending_call() -> (
        *mut kafka_admin_Admin_t,
        *mut crate::ffi::admin::list_topics_result::kafka_admin_ListTopicsResult_t,
    ) {
        // SAFETY: Test code: every handle is live until destroyed once; `err` is a valid slot.
        unsafe {
            let props = kafka_Map_new();
            let (bootstrap, address) = (c"bootstrap.servers", c"127.0.0.1:1");
            kafka_Map_put(props, bootstrap.as_ptr() as *mut c_void, address.as_ptr() as *mut c_void);
            let mut err = std::ptr::null_mut();
            let config = kafka_admin_AdminClientConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            let admin = kafka_admin_AdminClient_create(config, &mut err);
            assert!(err.is_null());
            kafka_admin_AdminClientConfig_destroy(config);
            (admin, kafka_admin_Admin_list_topics(admin))
        }
    }

    /// [`admin_with_a_pending_call`] whose calls, the internal metadata call
    /// included, time out after 1.5 s (`default.api.timeout.ms`), so that a
    /// close without a timeout, which waits for them, returns soon.
    ///
    /// # Safety
    ///
    /// Test code: the caller destroys both handles.
    unsafe fn admin_with_a_pending_call_timing_out() -> (
        *mut kafka_admin_Admin_t,
        *mut crate::ffi::admin::list_topics_result::kafka_admin_ListTopicsResult_t,
    ) {
        // SAFETY: Test code: every handle is live until destroyed once; `err` is a valid slot.
        unsafe {
            let props = kafka_Map_new();
            for (key, value) in [
                (c"bootstrap.servers", c"127.0.0.1:1"),
                (c"default.api.timeout.ms", c"1500"),
                (c"request.timeout.ms", c"1000"),
            ] {
                kafka_Map_put(props, key.as_ptr() as *mut c_void, value.as_ptr() as *mut c_void);
            }
            let mut err = std::ptr::null_mut();
            let config = kafka_admin_AdminClientConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            let admin = kafka_admin_AdminClient_create(config, &mut err);
            assert!(err.is_null());
            kafka_admin_AdminClientConfig_destroy(config);
            (admin, kafka_admin_Admin_list_topics(admin))
        }
    }

    /// Cancels `token` after `ms` milliseconds, from another thread.
    fn cancel_after(
        token: *mut crate::ffi::cancellation_token::kafka_CancellationToken_t,
        ms: u64,
    ) -> std::thread::JoinHandle<()> {
        let token_ptr = SendPtr(token as *mut c_void);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(ms));
            let token_ptr = token_ptr;
            // SAFETY: Test code: the token outlives this thread, joined before it is destroyed.
            unsafe { crate::ffi::cancellation_token::kafka_CancellationToken_cancel(token_ptr.get() as *const _) };
        })
    }

    /// A cancelled close stops waiting, as Java's `KafkaAdminClient#close` stops at an
    /// interrupt of its join and throws nothing: the blocking form and its `_err` twin return
    /// at once without an error, the `_cb` twin queues `cb` at once, and the close finishes in
    /// the background, which keeps the runtime running after `_destroy`.
    #[test]
    fn a_cancelled_close_stops_waiting_without_an_error() {
        use crate::ffi::cancellation_token::{kafka_CancellationToken_destroy, kafka_CancellationToken_new};
        const GRACE: Duration = Duration::from_millis(3000);
        for form in ["plain", "err", "cb"] {
            // SAFETY: Test code: every handle is live until destroyed once below; `err` is a
            // valid slot; `close` outlives the destroy.
            unsafe {
                let (admin, result) = admin_with_a_pending_call();
                let token = kafka_CancellationToken_new();
                let canceller = cancel_after(token, 100);
                let close = Probe::default();
                let started = std::time::Instant::now();
                match form {
                    "plain" => kafka_admin_Admin_close_with_timeout(admin, GRACE.as_millis() as i64, token),
                    "err" => {
                        let mut err = std::ptr::null_mut();
                        kafka_admin_Admin_close_with_timeout_err(admin, GRACE.as_millis() as i64, token, &mut err);
                        assert!(err.is_null(), "Java's interrupted close throws nothing");
                    },
                    _ => {
                        kafka_admin_Admin_close_with_timeout_cb(
                            admin,
                            GRACE.as_millis() as i64,
                            token,
                            Some(on_opaque),
                            close.as_opaque(),
                        );
                        while close.fired().is_empty() && started.elapsed() < GRACE * 3 {
                            kafka_admin_Admin__execute_callbacks(admin);
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        assert_eq!(close.fired(), ["<no error>"]);
                    },
                }
                let stopped = started.elapsed();
                canceller.join().unwrap();
                assert!(stopped < GRACE / 2, "the wait stopped at the cancel ({form}): {stopped:?}");
                let runtime = (*(admin as *const AdminClassHandle)).runtime_for_test();
                kafka_admin_Admin_destroy(admin);
                // The result's futures keep the runtime running.
                kafka_admin_ListTopicsResult_destroy(result);
                crate::ffi::common::release_probe::wait_stopped(runtime);
                assert!(
                    started.elapsed() >= GRACE - Duration::from_millis(200),
                    "the close finished in the background, after its grace period ({form}): {:?}",
                    started.elapsed()
                );
                if form == "cb" {
                    assert_eq!(close.fired(), ["<no error>"], "exactly once");
                }
                kafka_CancellationToken_destroy(token);
            }
        }
    }

    /// A close cancelled before it starts returns once it published its
    /// hard-shutdown deadline, as Java's `KafkaAdminClient#close` publishes
    /// `hardShutdownTimeMs` before its join: a call made right after is
    /// refused, for the blocking close and its `_cb` twin alike.
    #[test]
    fn a_cancelled_close_returns_after_refusing_new_calls() {
        use crate::ffi::cancellation_token::{
            kafka_CancellationToken_cancel, kafka_CancellationToken_destroy, kafka_CancellationToken_new, register,
        };
        const GRACE: Duration = Duration::from_millis(3000);
        unsafe extern "C" fn ignore(_opaque: *mut c_void) {}
        for blocking in [true, false] {
            // SAFETY: Test code: every handle is live until destroyed once below.
            unsafe {
                let (admin, result) = admin_with_a_pending_call();
                let client = client_ref(admin, "admin");
                let token = kafka_CancellationToken_new();
                let cancellation = register(token);
                kafka_CancellationToken_cancel(token);
                let close = |admin: Arc<dyn Admin>| async move { admin.close_with_timeout(GRACE).await };
                if blocking {
                    client.close_blocking(cancellation, close);
                } else {
                    client.run_cb("kafka_admin_Admin_close_cb", cancellation, ignore, std::ptr::null_mut(), close);
                }
                let refused = client.block_on(client.admin.list_topics().names().get());
                assert_eq!(
                    refused.expect_err("refused").message(),
                    "Cannot accept new calls when AdminClient is closing.",
                    "{blocking}"
                );
                kafka_admin_Admin_destroy(admin);
                kafka_CancellationToken_destroy(token);
                kafka_admin_ListTopicsResult_destroy(result);
            }
        }
    }

    /// A close given a token that is already cancelled: the `_err` twin of the
    /// blocking form stores the `LocalIllegalStateError` (the blocking form, which
    /// cannot report it, aborts in `confluent_kafka.h`), the `_cb` twin logs it
    /// and still fires `cb` once, and the admin client stays open.
    #[test]
    fn a_close_with_an_already_cancelled_token_is_refused() {
        use crate::ffi::cancellation_token::{
            kafka_CancellationToken_cancel, kafka_CancellationToken_destroy, kafka_CancellationToken_new,
        };
        use crate::ffi::error_predicates::kafka_common_Error_is_local_illegal_state_error;
        // SAFETY: Test code: every handle is live until destroyed once below; `err` is a valid
        // slot; `close` outlives the destroy.
        unsafe {
            let (admin, result) = admin_with_a_pending_call();
            let token = kafka_CancellationToken_new();
            kafka_CancellationToken_cancel(token);
            let mut err = std::ptr::null_mut();
            kafka_admin_Admin_close_err(admin, token, &mut err);
            assert!(!err.is_null());
            assert_eq!(kafka_common_Error_is_local_illegal_state_error(err), 1);
            assert_eq!(
                std::ffi::CStr::from_ptr(kafka_common_Error_message(err)).to_str().unwrap(),
                "cancellation_token is already cancelled: an operation cannot be registered on it"
            );
            kafka_common_Error_destroy(err);
            let close = Probe::default();
            kafka_admin_Admin_close_cb(admin, token, Some(on_opaque), close.as_opaque());
            kafka_admin_Admin__execute_callbacks(admin);
            assert_eq!(close.fired(), ["<no error>"]);
            // Still open: a new call is accepted.
            let again = kafka_admin_Admin_list_topics(admin);
            kafka_admin_Admin_destroy(admin);
            assert_eq!(close.fired(), ["<no error>"], "exactly once");
            kafka_CancellationToken_destroy(token);
            kafka_admin_ListTopicsResult_destroy(again);
            kafka_admin_ListTopicsResult_destroy(result);
        }
    }

    /// Pumps `admin` until `fired` holds `n` outcomes.
    ///
    /// # Safety
    ///
    /// `admin` must be a live view.
    unsafe fn pump_until(admin: *const kafka_admin_Admin_t, fired: &Fired, n: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while fired.lock().unwrap().len() < n {
            assert!(std::time::Instant::now() < deadline, "{n} completions");
            // SAFETY: Per this function's `# Safety`.
            unsafe { kafka_admin_Admin__execute_callbacks(admin) };
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// A `KafkaAdminClient` whose I/O task ended moves to the runtime of closed
    /// clients, and its own runtime stops without a `_destroy`: at once when
    /// the close joined the task (`close`, `close_cb`), once the task exited
    /// when the close returned first (`close_with_timeout(0)` with a call
    /// pending, and a close cancelled during its grace period). A `get_cb` on
    /// the pending call's future, complete by then, still answers, a new call
    /// is refused, and `_destroy_err` succeeds.
    #[test]
    fn a_closed_admin_client_stops_its_own_runtime_before_its_destroy() {
        use crate::ffi::cancellation_token::{kafka_CancellationToken_destroy, kafka_CancellationToken_new};
        use crate::ffi::common::release_probe::wait_stopped;
        for form in ["close", "close_cb", "close_with_timeout_0", "cancelled"] {
            // SAFETY: Test code: every handle is live until destroyed once below; `err` is a valid
            // slot pointing at null before each call; `close` and `fired` outlive the completions,
            // pumped here.
            unsafe {
                let (admin, pending) = admin_with_a_pending_call_timing_out();
                let own = (*(admin as *const AdminClassHandle)).runtime_for_test();
                let pending = if form.starts_with("close") && form != "close_with_timeout_0" {
                    // Nothing pending: a close without a timeout returns once the I/O task exited.
                    kafka_admin_ListTopicsResult_destroy(pending);
                    None
                } else {
                    Some(pending)
                };
                match form {
                    "close" => kafka_admin_Admin_close(admin, std::ptr::null()),
                    "close_cb" => {
                        let close = Probe::default();
                        kafka_admin_Admin_close_cb(admin, std::ptr::null(), Some(on_opaque), close.as_opaque());
                        while close.fired().is_empty() {
                            kafka_admin_Admin__execute_callbacks(admin);
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        assert_eq!(close.fired(), ["<no error>"]);
                    },
                    "close_with_timeout_0" => kafka_admin_Admin_close_with_timeout(admin, 0, std::ptr::null()),
                    _ => {
                        let token = kafka_CancellationToken_new();
                        let canceller = cancel_after(token, 100);
                        kafka_admin_Admin_close_with_timeout(admin, 1500, token);
                        canceller.join().unwrap();
                        kafka_CancellationToken_destroy(token);
                    },
                }
                if pending.is_none() {
                    assert!(client_ref(admin, "admin").runtime.is_retired(), "retired by the close ({form})");
                }
                wait_stopped(own);
                assert!(client_ref(admin, "admin").runtime.is_retired(), "{form}");
                if let Some(pending) = pending {
                    let names = kafka_admin_ListTopicsResult_names(pending);
                    let fired = Fired::default();
                    kafka_common_KafkaFuture_get_cb(
                        names,
                        std::ptr::null(),
                        Some(record_completion),
                        &fired as *const Fired as *mut c_void,
                    );
                    pump_until(admin, &fired, 1);
                    assert!(fired.lock().unwrap()[0].is_some(), "the pending call failed ({form})");
                    kafka_common_KafkaFuture_destroy(names);
                    kafka_admin_ListTopicsResult_destroy(pending);
                }
                let refused = kafka_admin_Admin_list_topics(admin);
                let names = kafka_admin_ListTopicsResult_names(refused);
                let fired = Fired::default();
                kafka_common_KafkaFuture_get_cb(
                    names,
                    std::ptr::null(),
                    Some(record_completion),
                    &fired as *const Fired as *mut c_void,
                );
                pump_until(admin, &fired, 1);
                assert_eq!(
                    fired.lock().unwrap()[0].as_ref().map(|(_, _, message)| message.as_str()),
                    Some("Cannot accept new calls when AdminClient is closing."),
                    "{form}"
                );
                kafka_common_KafkaFuture_destroy(names);
                kafka_admin_ListTopicsResult_destroy(refused);
                let mut err = std::ptr::null_mut();
                kafka_admin_Admin_destroy_err(admin, &mut err);
                assert!(err.is_null(), "the destroy ({form})");
            }
        }
    }

    /// A `MockAdminClient`, which has no background task, moves to the runtime
    /// of closed clients when its close returns, and its own runtime stops
    /// without a `_destroy`; a `get_cb` on a future it completed before the
    /// close still answers, and `_destroy_err` succeeds. `close` and
    /// `close_cb` are covered.
    #[test]
    fn a_closed_mock_admin_client_stops_its_own_runtime_before_its_destroy() {
        use crate::ffi::admin::mock_admin_client::kafka_admin_MockAdminClient_destroy_err;
        use crate::ffi::common::release_probe::wait_stopped;
        for blocking in [true, false] {
            // SAFETY: Test code: every handle is live until destroyed once below; `err` is a valid
            // slot pointing at null before each call; `close` and `fired` outlive the completions,
            // pumped here.
            unsafe {
                let mut err = std::ptr::null_mut();
                let mock = built_mock(&mut err);
                assert!(err.is_null());
                let admin = kafka_admin_MockAdminClient__as_Admin(mock);
                let own = (*(mock as *const AdminClassHandle)).runtime_for_test();
                let result = kafka_admin_Admin_list_topics(admin);
                if blocking {
                    kafka_admin_Admin_close(admin, std::ptr::null());
                } else {
                    let close = Probe::default();
                    kafka_admin_Admin_close_cb(admin, std::ptr::null(), Some(on_opaque), close.as_opaque());
                    while close.fired().is_empty() {
                        kafka_admin_Admin__execute_callbacks(admin);
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    assert_eq!(close.fired(), ["<no error>"]);
                }
                assert!(
                    client_ref(admin, "admin").runtime.is_retired(),
                    "retired by the close ({blocking})"
                );
                wait_stopped(own);
                let names = kafka_admin_ListTopicsResult_names(result);
                let fired = Fired::default();
                kafka_common_KafkaFuture_get_cb(
                    names,
                    std::ptr::null(),
                    Some(record_completion),
                    &fired as *const Fired as *mut c_void,
                );
                pump_until(admin, &fired, 1);
                assert_eq!(*fired.lock().unwrap(), [None], "the completed call ({blocking})");
                kafka_common_KafkaFuture_destroy(names);
                kafka_admin_ListTopicsResult_destroy(result);
                kafka_admin_MockAdminClient_destroy_err(mock, &mut err);
                assert!(err.is_null(), "the destroy ({blocking})");
            }
        }
    }
}
