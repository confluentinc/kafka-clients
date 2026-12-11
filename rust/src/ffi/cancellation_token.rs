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

//! The package-less C helper `kafka_CancellationToken_t` (CLAUDE.md §4,
//! "Cancellation token"): a token a C caller passes to a blocking function or
//! to its `_cb` twin, and cancels from any thread to interrupt the call.
//!
//! It translates no Kafka class. Java interrupts the thread that waits
//! (`Thread.interrupt()`), and the blocking calls throw
//! `org.apache.kafka.common.errors.InterruptException` at the waits that check
//! the interrupt; a C thread has no interrupt, so the call is given the token
//! instead.
//!
//! # What cancelling does
//!
//! A cancel acts where a Java thread interrupt does, and nowhere else. Every
//! operation that receives a token runs inside [`Cancellation::run`], which
//! sets the task's interrupt
//! ([`thread_interrupt`](crate::common::internals::thread_interrupt)) to the
//! token; the waits of the client that translate Java's interrupt points stop
//! there once the token is cancelled, with an `InterruptError`. What the call
//! did before still happened, and the error then travels the path Java's
//! `InterruptException` takes. The interrupt is sticky, as Java's is (each
//! `InterruptException` interrupts the thread again): once a point stopped,
//! every later point of the same call stops at once too, until a point that
//! clears it. Where Java checks the interrupt before a ready result
//! (`CountDownLatch#await`, `Condition#await`, `addAndGet`) the interrupt
//! wins; elsewhere (`Future#get`, `Thread#join`) a ready result does. The
//! interrupt points:
//!
//! | Java member | Rust / FFI wait | First |
//! |---|---|---|
//! | `ApplicationEventHandler#addAndGet` (`Thread.interrupted()` after `add`: `subscribe`, `assign`, `seek`, `position`, `committed`, `currentLag`, offsets and metadata queries, `pause`, `resume`, `leaveGroupOnClose`, `applyNewAssignment`) | `ApplicationEventHandler::add_and_check_interrupt` in the consumer's and `ConsumerHandle`'s `submit_and_await`, `submit_and_await_for_close`, `add_and_get` | interrupt |
//! | `ConsumerUtils#getResult` (behind every `addAndGet`; `commitSync`'s two waits, `awaitPendingAsyncCommitsAndExecuteCommitCallbacks`, `unsubscribe`'s `processBackgroundEvents`, the reconciliation check of `AsyncKafkaConsumer#collectFetch`) | `await_event_completion`, `process_background_events_until`, `await_pending_async_commits_and_execute_commit_callbacks`, `submit_and_await_for_close`, `wait_reconciliation_check`, `add_and_get` | result |
//! | `FetchBuffer#awaitWakeup` (`AsyncKafkaConsumer#pollForFetches`) | the fetch-buffer wait of `poll_for_fetches`, its `Thread.interrupted()` with an expired timer | result (a pending wakeup) |
//! | `KafkaProducer#waitOnMetadata` (`send`, `partitionsFor`) | the `await_update` of `KafkaProducer::wait_on_metadata` | result |
//! | `KafkaProducer#awaitTopicMetadata` (`sendOffsetsToTransaction`, before the AddOffsetsToTxn request is enqueued) | the `await_update` of `KafkaProducer::await_topic_metadata` | result |
//! | `BufferPool#allocate` (`send`) | `BufferPool::await_memory` | interrupt |
//! | `KafkaProducer#flush` (`ProduceRequestResult#awaitAllDependents`, the delivery callbacks running inside it) | `RecordAccumulator::await_flush_completion`, then (a `KafkaProducer`'s) the wait for its batches' C delivery reports, which stops at once | interrupt |
//! | `TransactionalRequestResult#await` (`initTransactions`, `sendOffsetsToTransaction`, `commitTransaction`, `abortTransaction`; the EndTxn waits for the batches, whose delivery callbacks run first) | `TransactionalRequestResult::await_result_timeout`; for the commit and abort `TransactionalRequestResult::await_completion_timeout`, then (a `KafkaProducer`'s) the wait for its batches' C delivery reports before the result is acknowledged, which stops at once and leaves it unacknowledged | interrupt |
//! | `KafkaProducer#close` (the `ioThread` joins, the delivery callbacks running inside them) | `KafkaProducer::await_sender_handle`, `KafkaProducer::await_sender_handle_indefinitely` (the force-closed sender, left for a later close to join), then (a `KafkaProducer`'s) the wait for the C delivery reports, which stops at once, also when the cancel came before it; the close goes on without waiting | result |
//! | `AsyncKafkaConsumer#close` (`firstException`, an `InterruptException` thrown as itself) | the close's waits above; the close goes on | — |
//! | `Deserializers#close` (an `InterruptException` rethrown as itself) | `Deserializers::close` | — |
//! | `KafkaAdminClient#close` (the join: logged, no exception) | `kafka_admin_Admin_close*`: the caller stops waiting, the close goes on in the background | result |
//! | `KafkaFuture#get` (`CompletableFuture#get`) | the wait of `kafka_common_KafkaFuture_get*` ([`Cancellation::interruptible`]) | result |
//! | `FutureRecordMetadata#get` (`ProduceRequestResult#await`, a `CountDownLatch#await`; the future of a `send`) | the wait of `kafka_common_KafkaFuture_get*` on a send's future, which stops at once while it runs the delivery callbacks | interrupt |
//!
//! The point that clears the interrupt, a Java wait whose
//! `InterruptedException` is caught and only logged:
//!
//! | Java member | Rust wait |
//! |---|---|
//! | `ConsumerNetworkThread#closeInternal` (its `join()`) | the background task's join in `AsyncKafkaConsumer::close_internal`: the close stops waiting, the task finishes on its own |
//!
//! Nothing else is interrupted: a C serializer, deserializer, listener or
//! callback that is running finishes and reports, and the arguments it was
//! passed stay valid until then: none of those waits runs while a serde or
//! listener is outstanding, and a delivery callback, which an interrupted
//! producer `flush` or `close` leaves to fire later, owns its arguments. So a `send` whose serializer runs when the token is cancelled
//! goes on to its next interrupt point, and a `poll` that is deserializing
//! returns its records: nothing after `FetchBuffer#awaitWakeup` checks the
//! interrupt.
//!
//! A close goes on after an interrupt point stopped, as Java's does,
//! recording the first error, and reports it at its end; a cancel after its
//! last interrupt point leaves the close's own outcome. As Java's, an
//! interrupted `KafkaProducer` `flush` or `close` returns at once: it waits
//! neither for the force-closed I/O task nor for the delivery callbacks that
//! have not reported yet. A blocking call that runs the queued delivery
//! callbacks while it waits starts none after the cancel, and returns once
//! the one running on its thread returned (a running C method is never cut
//! off), the reports that one made then not counting; one that waits for
//! another thread's pump stops at once. Those callbacks still fire exactly once, later,
//! through `kafka_producer_Producer__execute_callbacks`, and their reports
//! through `kafka_producer_Producer__set_callback_result` are accepted after
//! the call returned; a second, ordinary close joins the I/O task.
//! The reports of records that failed inside `send`, whose callbacks Java runs
//! in `send`, are no interrupt point of a `flush`, a commit or an abort: they
//! wait for them and keep their outcome. A `MockProducer`'s flush, close,
//! commit and abort have no interrupt point.
//!
//! A C interface method that sees the cancel (through
//! [`kafka_CancellationToken_on_cancel`]) stops itself by reporting
//! `kafka_common_Error_interrupt(message)`, as a Java listener throws
//! `InterruptException`; the call fails with its first error, as Java's does.
//!
//! # The token the interface methods receive
//!
//! The methods a C caller implements receive the token of the operation that
//! runs them ([`current_token`], a task-local [`Cancellation::run`] sets),
//! `NULL` when it has none; a serde the application runs through an invoker
//! and every `configure` receive `NULL`. A delivery callback and the function
//! of a future take no token: no operation runs them, they fire when the
//! record or the future completes.
//!
//! # Hooks
//!
//! [`kafka_CancellationToken_on_cancel`] registers `fn(opaque)`, which
//! [`kafka_CancellationToken_cancel`] runs once, on its own thread, in
//! registration order, after marking the token cancelled and outside the
//! token's lock; a hook added to a cancelled token runs at once.
//! [`kafka_CancellationToken_remove_on_cancel`] removes one, waiting for it
//! when `cancel` runs it on another thread, as .NET's
//! `CancellationTokenRegistration.Dispose` does, so its `opaque` can be freed
//! after.
//!
//! An operation registered on a token that is already cancelled is a mistake of
//! the caller: [`register`] panics, and the export's `#[ffi_guard]` reports it as
//! a `kafka_common_Error_LOCAL_ILLEGAL_STATE` through the export's error channel
//! (see the header's cancellation-token section for the exports without one).

use std::future::Future;

use std::collections::VecDeque;
use std::ffi::c_void;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::ThreadId;

use tokio_util::sync::CancellationToken;

use crate::common::Error;
use crate::common::errors::InterruptError;
use crate::common::internals::thread_interrupt;
use crate::ffi::ffi_guard;
use crate::ffi::precondition::{fail, require_fn, require_ref};

/// A cancellation token for the functions that wait.
///
/// `NULL` where a function takes one means no cancellation. A function takes
/// the token borrowed, a blocking function for the duration of the call (the
/// header preamble says for how long any other one does). The token is
/// thread-safe:
/// `kafka_CancellationToken_cancel` may run on another thread while a call
/// waits on it.
#[repr(C)]
// a token standing for Java's thread interrupt (CLAUDE.md §4, cancellation token)
#[doc(alias = "rust-only")]
pub struct kafka_CancellationToken_t {
    _private: [u8; 0],
}

/// What a `kafka_CancellationToken_t` handle points at: the token, and the
/// hooks `kafka_CancellationToken_on_cancel` registered.
struct TokenInner {
    token: CancellationToken,
    hooks: Mutex<Hooks>,
    /// Signalled each time a hook `cancel` runs has returned, for a
    /// `kafka_CancellationToken_remove_on_cancel` waiting for it.
    hook_returned: Condvar,
}

impl TokenInner {
    fn new() -> Self {
        Self {
            token: CancellationToken::new(),
            hooks: Mutex::new(Hooks::default()),
            hook_returned: Condvar::new(),
        }
    }

    /// The hooks, through a poisoned lock too: nothing panics while holding it.
    fn hooks(&self) -> MutexGuard<'_, Hooks> {
        self.hooks.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The hooks of a token, in registration order, and the one `cancel` runs.
#[derive(Default)]
struct Hooks {
    /// Whether `cancel` started running the hooks: a hook added later runs at
    /// once.
    cancelled: bool,
    /// The last id handed out; ids start at 1, 0 meaning a hook that ran at
    /// once.
    last_id: i64,
    pending: VecDeque<Hook>,
    /// The hook `cancel` is running, and the thread running it.
    running: Option<(i64, ThreadId)>,
}

/// A hook: `fun(opaque)`.
struct Hook {
    id: i64,
    fun: OnCancelFn,
    opaque: crate::ffi::callback_queue::SendPtr,
}

/// A hook's function, not null.
type OnCancelFn = unsafe extern "C" fn(opaque: *mut c_void);

/// What a cancel is, the message of the `InterruptError` an interrupt point
/// raises when Java's `InterruptException` takes its cause's.
pub(crate) const INTERRUPTED: &str = "The operation was cancelled through its kafka_CancellationToken_t";

/// The error a cancelled wait reports: Java's `InterruptException`.
pub(crate) fn interrupted() -> Error {
    Error::Interrupt(InterruptError::new(INTERRUPTED))
}

/// The registration of one operation on a token, or on none: the token's
/// `CancellationToken`, and the C handle it was registered from, which the
/// interface methods the operation invokes receive ([`current_token`]).
#[derive(Clone, Default)]
pub(crate) struct Cancellation(Option<CancellationToken>, TokenPtr);

/// The C handle of a token, `NULL` for none. The caller keeps it alive while
/// the operation registered on it runs (a blocking call, or a `_cb` twin
/// until its completion is queued), so it is sound to send between threads
/// and to hand to the interface methods the operation invokes.
#[derive(Clone, Copy)]
struct TokenPtr(*const kafka_CancellationToken_t);

impl Default for TokenPtr {
    fn default() -> Self {
        Self(std::ptr::null())
    }
}

// SAFETY: only the address crosses threads; the token it points at is thread-safe and the C
// caller keeps it alive for the operation (see the type's docs).
unsafe impl Send for TokenPtr {}
// SAFETY: as above.
unsafe impl Sync for TokenPtr {}

tokio::task_local! {
    /// The C token of the operation the current task polls, which the
    /// interface methods it invokes receive.
    static TOKEN: TokenPtr;
}

impl Cancellation {
    /// No token: the operation is never cancelled.
    pub(crate) fn none() -> Self {
        Self::default()
    }

    /// A registration on `token` with no C handle, for the unit tests.
    #[cfg(test)]
    pub(crate) fn of(token: CancellationToken) -> Self {
        Self(Some(token), TokenPtr::default())
    }

    /// Completes once the token is cancelled; never without a token.
    pub(crate) async fn cancelled(&self) {
        match &self.0 {
            Some(token) => token.cancelled().await,
            None => std::future::pending().await,
        }
    }

    /// Whether the operation was registered on a token.
    pub(crate) fn is_registered(&self) -> bool {
        self.0.is_some()
    }

    /// Whether the token was cancelled; never without a token.
    pub(crate) fn is_cancelled(&self) -> bool {
        self.0.as_ref().is_some_and(CancellationToken::is_cancelled)
    }

    /// Runs `op`, which stops with an `InterruptError` at each interrupt point
    /// it reaches once the token is cancelled (see the module docs), its
    /// interface methods receiving the token. Allocates nothing.
    pub(crate) async fn run<F: Future>(&self, op: F) -> F::Output {
        let op = TOKEN.scope(self.1, op);
        match &self.0 {
            Some(token) => thread_interrupt::scope(token.clone(), INTERRUPTED, op).await,
            // Not interrupted by the call the calling thread may be inside (an operation a
            // listener makes, without a token, from inside a `poll` that has one).
            None => thread_interrupt::without_interrupt(op).await,
        }
    }

    /// An interrupt point of the C FFI itself (`KafkaFuture#get`): waits for
    /// `wait` unless the token is cancelled first, then returns
    /// [`interrupted`]. When both are in, a ready result wins
    /// (`CompletableFuture#get`), unless `interrupt_first`
    /// (`FutureRecordMetadata#get`, a `CountDownLatch#await`).
    pub(crate) async fn interruptible<T>(
        &self,
        interrupt_first: bool,
        wait: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        let Some(token) = &self.0 else {
            return wait.await;
        };
        tokio::select! {
            biased;
            () = token.cancelled(), if interrupt_first => Err(interrupted()),
            result = wait => result,
            () = token.cancelled() => Err(interrupted()),
        }
    }
}

/// The token of the operation the current task runs, which an interface
/// method it invokes receives: `NULL` outside an operation registered on a
/// token (a delivery callback fired by the background task, a serde an
/// invoker runs). Valid for as long as the operation runs, so until the
/// method reports.
pub(crate) fn current_token() -> *const kafka_CancellationToken_t {
    TOKEN.try_with(|token| token.0).unwrap_or(std::ptr::null())
}

/// Registers an operation on the token `token`, `NULL` meaning none.
///
/// # Panics
///
/// When `token` is already cancelled, with a
/// [`LocalIllegalStateError`](crate::common::errors::LocalIllegalStateError)
/// that the export's `#[ffi_guard]` reports unchanged.
///
/// # Safety
///
/// `token` must be `NULL` or a live token, alive for this call.
pub(crate) unsafe fn register(token: *const kafka_CancellationToken_t) -> Cancellation {
    if token.is_null() {
        return Cancellation::none();
    }
    // SAFETY: Per this function's `# Safety`, `token` is a live token, a `TokenInner` from
    // `kafka_CancellationToken_new`, alive for this call; the reference is used only here.
    let inner = unsafe { require_ref::<_, TokenInner>(token, "cancellation_token") };
    if inner.token.is_cancelled() {
        fail(Error::local_illegal_state(
            "cancellation_token is already cancelled: an operation cannot be registered on it",
        ))
    }
    Cancellation(Some(inner.token.clone()), TokenPtr(token))
}

/// Returns a new token, not cancelled.
///
/// # Returns
///
/// A new token.
///
/// # Safety
///
/// The token is owned by the caller, which frees it with
/// `kafka_CancellationToken_destroy` once no call it was passed to borrows it
/// any more (the header preamble says for how long a call does).
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_CancellationToken_new() -> *mut kafka_CancellationToken_t {
    Box::into_raw(Box::new(TokenInner::new())) as *mut kafka_CancellationToken_t
}

/// Cancels the token, as Java's `Thread.interrupt()` interrupts a thread:
/// each call registered on it stops at its next interrupt point with a
/// `kafka_common_Error_is_interrupt_error` error (see the header preamble);
/// a consumer or producer close goes on, its later points stopping at once
/// (a `KafkaProducer`'s waits neither for its I/O task nor for the pending
/// delivery reports, as Java's does not), and reports it, an admin close
/// returns at once without an error. Then runs the hooks. A second call does
/// nothing.
///
/// # Safety
///
/// `self_` must be a live token. It may be called from any thread, while
/// other threads wait on the token.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_CancellationToken_cancel(self_: *const kafka_CancellationToken_t) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live token, a `TokenInner` from
    // `kafka_CancellationToken_new`; the reference is used only during this call, and the token is
    // thread-safe, so a shared reference while other threads wait is sound.
    let inner = unsafe { require_ref::<_, TokenInner>(self_, "self_") };
    // The token first: a hook `on_cancel` runs at once, on seeing the flag below, must read the
    // token cancelled, as the hooks this call runs do.
    inner.token.cancel();
    let first = !std::mem::replace(&mut inner.hooks().cancelled, true);
    if !first {
        return;
    }
    let current = std::thread::current().id();
    loop {
        // The lock is not held while the hook runs, so the hook may call `is_cancelled`,
        // `on_cancel` and `remove_on_cancel` on this token.
        let hook = {
            let mut hooks = inner.hooks();
            let Some(hook) = hooks.pending.pop_front() else { break };
            hooks.running = Some((hook.id, current));
            hook
        };
        // SAFETY: `fun` and `opaque` are the pair `kafka_CancellationToken_on_cancel` registered,
        // whose `# Safety` keeps `opaque` alive until the hook ran or was removed; it has not been
        // removed (it was still pending), and it runs once, here. A C function cannot unwind.
        unsafe { (hook.fun)(hook.opaque.get()) };
        inner.hooks().running = None;
        inner.hook_returned.notify_all();
    }
}

/// Returns 1 when the token was cancelled, 0 otherwise.
///
/// # Returns
///
/// 1 when `kafka_CancellationToken_cancel` was called on the token, else 0.
///
/// # Safety
///
/// `self_` must be a live token.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_CancellationToken_is_cancelled(self_: *const kafka_CancellationToken_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live token, a `TokenInner` from
    // `kafka_CancellationToken_new`; the reference is used only during this call.
    i8::from(unsafe { require_ref::<_, TokenInner>(self_, "self_") }.token.is_cancelled())
}

/// The function a hook registered with `kafka_CancellationToken_on_cancel`
/// runs, with the hook's `opaque`.
#[expect(non_camel_case_types)]
pub type kafka_CancellationToken_on_cancel_fn_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;

/// Registers `fn(opaque)` to run when the token is cancelled:
/// `kafka_CancellationToken_cancel` runs every hook once, on the thread
/// calling it, in registration order, after marking the token cancelled and
/// outside any lock of the token, so a hook may call
/// `kafka_CancellationToken_is_cancelled`, `kafka_CancellationToken_on_cancel`
/// or `kafka_CancellationToken_remove_on_cancel` on it. On a token already
/// cancelled the hook runs at once, on this thread. A hook may only signal:
/// it runs inside `cancel`, so it
/// must not block nor call into a client. An interface method that received
/// the token can register one to learn of the cancel, and then report
/// `kafka_common_Error_interrupt` from where it runs.
///
/// # Parameters
///
/// - `fn` - the hook's function; `NULL` is refused
/// - `opaque` - passed to `fn`
///
/// # Returns
///
/// The registration's id, for `kafka_CancellationToken_remove_on_cancel`;
/// 0 when the hook already ran, the token being cancelled.
///
/// # Safety
///
/// `self_` must be a live token. `opaque` must stay valid until the hook ran
/// or was removed (`kafka_CancellationToken_remove_on_cancel`), or the token
/// was destroyed, which drops its hooks without running them.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_CancellationToken_on_cancel(
    self_: *const kafka_CancellationToken_t,
    r#fn: kafka_CancellationToken_on_cancel_fn_t,
    opaque: *mut c_void,
) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live token, a `TokenInner` from
    // `kafka_CancellationToken_new`; the reference is used only during this call.
    let inner = unsafe { require_ref::<_, TokenInner>(self_, "self_") };
    let fun = require_fn(r#fn, "fn");
    {
        let mut hooks = inner.hooks();
        if !hooks.cancelled {
            hooks.last_id += 1;
            let id = hooks.last_id;
            hooks
                .pending
                .push_back(Hook { id, fun, opaque: crate::ffi::callback_queue::SendPtr(opaque) });
            return id;
        }
    }
    // SAFETY: `fun` and `opaque` are the caller's pair, `opaque` valid for this call per this
    // function's `# Safety`; the hook runs once, here, outside the lock.
    unsafe { fun(opaque) };
    0
}

/// Removes the hook `id` registered with `kafka_CancellationToken_on_cancel`,
/// so that it does not run; once this returns its `opaque` may be freed. If
/// `kafka_CancellationToken_cancel` is running it on another thread, this
/// waits until it returned; a hook removing itself returns at once. An id that
/// already ran or was already removed, or 0, is ignored.
///
/// # Parameters
///
/// - `id` - what `kafka_CancellationToken_on_cancel` returned
///
/// # Safety
///
/// `self_` must be a live token.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_CancellationToken_remove_on_cancel(self_: *const kafka_CancellationToken_t, id: i64) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live token, a `TokenInner` from
    // `kafka_CancellationToken_new`; the reference is used only during this call.
    let inner = unsafe { require_ref::<_, TokenInner>(self_, "self_") };
    let current = std::thread::current().id();
    let mut hooks = inner.hooks();
    if let Some(at) = hooks.pending.iter().position(|hook| hook.id == id) {
        hooks.pending.remove(at);
        return;
    }
    while matches!(hooks.running, Some((running, thread)) if running == id && thread != current) {
        hooks = inner.hook_returned.wait(hooks).unwrap_or_else(PoisonError::into_inner);
    }
}

/// Frees the token, dropping its hooks without running them.
///
/// # Safety
///
/// `self_` must be `NULL` or a token not yet destroyed, which no call it was
/// passed to still uses.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_CancellationToken_destroy(self_: *mut kafka_CancellationToken_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, the
        // `Box::into_raw` of `kafka_CancellationToken_new` not yet destroyed, so `from_raw`
        // reclaims that allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut TokenInner) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn a_new_token_is_not_cancelled_until_cancel() {
        let token = kafka_CancellationToken_new();
        // SAFETY: `token` is the live token just created, destroyed last.
        unsafe {
            assert_eq!(kafka_CancellationToken_is_cancelled(token), 0);
            kafka_CancellationToken_cancel(token);
            assert_eq!(kafka_CancellationToken_is_cancelled(token), 1);
            kafka_CancellationToken_cancel(token);
            assert_eq!(kafka_CancellationToken_is_cancelled(token), 1, "a second cancel does nothing");
            kafka_CancellationToken_destroy(token);
            kafka_CancellationToken_destroy(std::ptr::null_mut());
        }
    }

    #[test]
    fn registering_on_a_cancelled_token_panics_with_an_illegal_state_error() {
        let token = kafka_CancellationToken_new();
        // SAFETY: `token` is the live token just created.
        unsafe { kafka_CancellationToken_cancel(token) };
        // SAFETY: as above.
        let panic = std::panic::catch_unwind(|| unsafe { register(token) }).err().expect("panics");
        let error = &panic
            .downcast_ref::<crate::ffi::precondition::PreconditionPanic>()
            .expect("a precondition")
            .0;
        assert!(error.is_local_illegal_state_error(), "{error:?}");
        assert_eq!(
            error.to_string(),
            "LocalIllegalStateError: cancellation_token is already cancelled: an operation cannot be registered on it"
        );
        // SAFETY: as above, destroyed once.
        unsafe { kafka_CancellationToken_destroy(token) };
    }

    /// An interrupt point, as the client's waits that translate Java's are.
    async fn interrupt_point<F: Future>(wait: F) -> Result<F::Output, Error> {
        thread_interrupt::interruptible(wait, thread_interrupt::cause_message).await
    }

    #[tokio::test]
    async fn a_cancel_stops_every_registered_call_at_its_interrupt_point() {
        let token = kafka_CancellationToken_new();
        // SAFETY: `token` is the live token just created.
        let (a, b) = unsafe { (register(token), register(token)) };
        let first = tokio::spawn(async move { a.run(interrupt_point(std::future::pending::<()>())).await });
        let second = tokio::spawn(async move { b.run(interrupt_point(std::future::pending::<()>())).await });
        tokio::task::yield_now().await;
        // SAFETY: as above; the calls hold their own clones, so the token is destroyed once here.
        unsafe {
            kafka_CancellationToken_cancel(token);
            kafka_CancellationToken_destroy(token);
        }
        for result in [first.await.expect("joins"), second.await.expect("joins")] {
            let error = result.expect_err("cancelled");
            assert!(error.is_interrupt_error(), "{error:?}");
            assert_eq!(error.to_string(), format!("InterruptError: {INTERRUPTED}"));
        }
    }

    #[tokio::test]
    async fn no_token_never_interrupts_and_a_ready_result_wins() {
        let none = Cancellation::none();
        assert_eq!(none.run(interrupt_point(async { 7 })).await.expect("done"), 7);
        assert_eq!(none.interruptible(false, async { Ok(7) }).await.expect("done"), 7);
        assert_eq!(none.interruptible(true, async { Ok(7) }).await.expect("done"), 7);
        let token = CancellationToken::new();
        let cancellation = Cancellation::of(token.clone());
        token.cancel();
        assert_eq!(
            cancellation
                .run(interrupt_point(async { 8 }))
                .await
                .expect("a ready result wins"),
            8
        );
        assert_eq!(
            cancellation
                .interruptible(false, async { Ok(8) })
                .await
                .expect("a ready result wins"),
            8
        );
        assert!(
            cancellation
                .interruptible(true, async { Ok(8) })
                .await
                .expect_err("the cancel is checked first")
                .is_interrupt_error()
        );
        assert!(
            cancellation
                .interruptible(false, std::future::pending::<Result<(), Error>>())
                .await
                .expect_err("cancelled")
                .is_interrupt_error()
        );
    }

    /// A cancel does not stop a wait that is no interrupt point, such as a
    /// C method's report: the call stops at the interrupt point after it.
    #[tokio::test]
    async fn a_cancel_acts_only_at_an_interrupt_point() {
        let token = CancellationToken::new();
        let cancellation = Cancellation::of(token.clone());
        let (report_tx, report_rx) = tokio::sync::oneshot::channel::<()>();
        let (reported_tx, reported_rx) = tokio::sync::oneshot::channel::<()>();
        let waiting = tokio::spawn(async move {
            cancellation
                .run(async move {
                    let _ = report_rx.await;
                    let _ = reported_tx.send(());
                    interrupt_point(std::future::pending::<()>()).await
                })
                .await
        });
        tokio::task::yield_now().await;
        token.cancel();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "the report is no interrupt point");
        report_tx.send(()).expect("the operation waits");
        reported_rx.await.expect("the operation went on after the report");
        let error = waiting.await.expect("joins").expect_err("interrupted at the next point");
        assert!(error.is_interrupt_error(), "{error:?}");
    }

    /// The interrupt is sticky, as Java's `InterruptException` interrupts the
    /// thread again: a close that goes on after its first interrupt point
    /// stops at each later one at once and keeps its first error; one
    /// cancelled after its last point keeps its own outcome.
    #[tokio::test]
    async fn every_later_point_stops_too_and_a_cancel_after_the_last_point_changes_nothing() {
        let token = CancellationToken::new();
        let cancellation = Cancellation::of(token.clone());
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let waiting = tokio::spawn(async move {
            cancellation
                .run(async move {
                    let first = interrupt_point(std::future::pending::<()>()).await.err();
                    let waited = std::time::Duration::from_secs(5);
                    let second = tokio::time::timeout(waited, interrupt_point(release_rx)).await;
                    (first, second)
                })
                .await
        });
        tokio::task::yield_now().await;
        token.cancel();
        let (first, second) = waiting.await.expect("joins");
        assert!(first.expect("the first point stops").is_interrupt_error());
        let second = second.expect("the second point stops at once, without waiting");
        assert!(second.expect_err("interrupted").is_interrupt_error());
        drop(release_tx);

        let token = CancellationToken::new();
        let cancellation = Cancellation::of(token.clone());
        let closed = cancellation
            .run(async {
                interrupt_point(async {}).await?;
                token.cancel();
                // A step after the last interrupt point (`closeQuietly`).
                Ok::<_, Error>(3)
            })
            .await;
        assert_eq!(closed.expect("no point saw the cancel"), 3);
    }

    #[tokio::test]
    async fn the_interface_methods_receive_the_token_and_a_call_without_one_is_not_interrupted() {
        let token = kafka_CancellationToken_new();
        // SAFETY: `token` is the live token just created, destroyed last.
        let cancellation = unsafe { register(token) };
        // SAFETY: as above.
        unsafe { kafka_CancellationToken_cancel(token) };
        let seen = cancellation
            .run(async {
                let nested = Cancellation::none()
                    .run(async {
                        let waited = std::time::Duration::from_millis(20);
                        let pending = interrupt_point(std::future::pending::<()>());
                        (current_token(), tokio::time::timeout(waited, pending).await.is_err())
                    })
                    .await;
                (
                    current_token(),
                    nested,
                    interrupt_point(std::future::pending::<()>()).await.is_err(),
                )
            })
            .await;
        assert_eq!(seen, (token as *const _, (std::ptr::null(), true), true));
        // SAFETY: `token` is the live token created above, destroyed once here.
        unsafe { kafka_CancellationToken_destroy(token) };
        assert!(current_token().is_null(), "outside an operation");
        assert!(Cancellation::none().run(async { current_token() }).await.is_null());
    }

    /// Running an operation with a token allocates nothing (CLAUDE.md §13): the
    /// interrupt and the C token live in the operation's own future.
    #[tokio::test(flavor = "current_thread")]
    async fn running_an_operation_with_a_token_allocates_nothing() {
        let token = kafka_CancellationToken_new();
        // SAFETY: `token` is the live token just created, destroyed last.
        let cancellation = unsafe { register(token) };
        let op = async { (current_token(), interrupt_point(async { 1 }).await.expect("not cancelled")) };
        assert_eq!(cancellation.run(op).await.1, 1);
        let count = {
            let _guard = crate::AllocTrackingGuard::new();
            for _ in 0..16 {
                let op = async { (current_token(), interrupt_point(async { 1 }).await.expect("not cancelled")) };
                assert_eq!(cancellation.run(op).await, (token as *const _, 1));
            }
            crate::AllocTrackingGuard::count()
        };
        // SAFETY: `token` is the live token created above, destroyed once here.
        unsafe { kafka_CancellationToken_destroy(token) };
        assert_eq!(count, 0);
    }

    /// What the hooks below record: the hooks that ran, in order, each with
    /// whether the token read cancelled inside it.
    #[derive(Default)]
    struct Ran(std::sync::Mutex<Vec<(usize, bool)>>);

    /// A hook's `opaque`: the record, the hook's number and its token.
    struct HookState {
        ran: Arc<Ran>,
        n: usize,
        token: *const kafka_CancellationToken_t,
    }

    unsafe extern "C" fn record_hook(opaque: *mut c_void) {
        // SAFETY: Test code: `opaque` is a live `HookState` and its token a live token.
        let state = unsafe { &*(opaque as *const HookState) };
        // SAFETY: as above.
        let cancelled = unsafe { kafka_CancellationToken_is_cancelled(state.token) } == 1;
        state.ran.0.lock().unwrap().push((state.n, cancelled));
    }

    #[test]
    fn hooks_run_once_in_order_on_cancel_and_a_removed_one_does_not() {
        let token = kafka_CancellationToken_new();
        let ran = Arc::new(Ran::default());
        let states: Vec<HookState> = (1..=3).map(|n| HookState { ran: Arc::clone(&ran), n, token }).collect();
        // SAFETY: Test code: `token` is live until destroyed last and every `HookState` outlives it.
        unsafe {
            let ids: Vec<i64> = states
                .iter()
                .map(|state| {
                    kafka_CancellationToken_on_cancel(token, Some(record_hook), state as *const _ as *mut c_void)
                })
                .collect();
            assert_eq!(ids, [1, 2, 3]);
            kafka_CancellationToken_remove_on_cancel(token, ids[1]);
            assert!(ran.0.lock().unwrap().is_empty(), "nothing runs before the cancel");
            kafka_CancellationToken_cancel(token);
            assert_eq!(
                *ran.0.lock().unwrap(),
                [(1, true), (3, true)],
                "in order, the token already cancelled"
            );
            kafka_CancellationToken_cancel(token);
            kafka_CancellationToken_remove_on_cancel(token, ids[0]);
            kafka_CancellationToken_remove_on_cancel(token, 0);
            assert_eq!(ran.0.lock().unwrap().len(), 2, "once each; removing a hook that ran is a no-op");
            kafka_CancellationToken_destroy(token);
        }
    }

    #[test]
    fn a_hook_added_to_a_cancelled_token_runs_at_once_and_destroy_runs_none() {
        let ran = Arc::new(Ran::default());
        let token = kafka_CancellationToken_new();
        let state = HookState { ran: Arc::clone(&ran), n: 1, token };
        // SAFETY: Test code: `token` is live until destroyed and `state` outlives it.
        unsafe {
            kafka_CancellationToken_cancel(token);
            assert_eq!(
                kafka_CancellationToken_on_cancel(token, Some(record_hook), &state as *const _ as *mut c_void),
                0
            );
            assert_eq!(*ran.0.lock().unwrap(), [(1, true)], "ran at once, on this thread");
            kafka_CancellationToken_destroy(token);
        }
        let token = kafka_CancellationToken_new();
        let state = HookState { ran: Arc::clone(&ran), n: 2, token };
        // SAFETY: as above.
        unsafe {
            kafka_CancellationToken_on_cancel(token, Some(record_hook), &state as *const _ as *mut c_void);
            kafka_CancellationToken_destroy(token);
        }
        assert_eq!(ran.0.lock().unwrap().len(), 1, "destroy drops the hooks without running them");
    }

    #[test]
    fn a_null_hook_is_refused_with_a_null_pointer_error() {
        let token = kafka_CancellationToken_new();
        let mut err = std::ptr::null_mut();
        // SAFETY: Test code: `token` is live until destroyed; `err` a valid slot.
        unsafe {
            assert_eq!(
                kafka_CancellationToken_on_cancel_err(token, None, std::ptr::null_mut(), &mut err),
                -1,
                "the failure value"
            );
            assert!(!err.is_null());
            let error = &crate::ffi::common::error_ref(err, "err").error;
            assert!(error.is_local_null_pointer_error(), "{error:?}");
            crate::ffi::common::kafka_common_Error_destroy(err);
            kafka_CancellationToken_destroy(token);
        }
    }

    /// A hook that re-enters its token: registers a second hook (which runs
    /// at once, the token being cancelled) and removes itself.
    struct Reentrant {
        token: *const kafka_CancellationToken_t,
        id: std::sync::atomic::AtomicI64,
        inner: HookState,
    }

    unsafe extern "C" fn reentrant_hook(opaque: *mut c_void) {
        // SAFETY: Test code: `opaque` is the live `Reentrant`, its token live.
        unsafe {
            let state = &*(opaque as *const Reentrant);
            assert_eq!(kafka_CancellationToken_is_cancelled(state.token), 1);
            let inner = &state.inner as *const HookState as *mut c_void;
            assert_eq!(kafka_CancellationToken_on_cancel(state.token, Some(record_hook), inner), 0);
            kafka_CancellationToken_remove_on_cancel(state.token, state.id.load(Ordering::SeqCst));
        }
    }

    #[test]
    fn a_hook_may_call_back_into_its_token_without_deadlocking() {
        let token = kafka_CancellationToken_new();
        let ran = Arc::new(Ran::default());
        let state = Reentrant {
            token,
            id: std::sync::atomic::AtomicI64::new(0),
            inner: HookState { ran: Arc::clone(&ran), n: 7, token },
        };
        // SAFETY: Test code: `token` is live until destroyed and `state` outlives it.
        unsafe {
            let id = kafka_CancellationToken_on_cancel(token, Some(reentrant_hook), &state as *const _ as *mut c_void);
            state.id.store(id, Ordering::SeqCst);
            kafka_CancellationToken_cancel(token);
            kafka_CancellationToken_destroy(token);
        }
        assert_eq!(*ran.0.lock().unwrap(), [(7, true)]);
    }

    #[test]
    fn a_hook_registered_while_cancel_runs_reads_the_token_cancelled() {
        for _ in 0..500 {
            let token = kafka_CancellationToken_new();
            let ran = Arc::new(Ran::default());
            let state = HookState { ran: Arc::clone(&ran), n: 1, token };
            let token_ptr = crate::ffi::callback_queue::SendPtr(token.cast());
            let state_ptr = crate::ffi::callback_queue::SendPtr(&state as *const HookState as *mut c_void);
            let start = Arc::new(std::sync::Barrier::new(2));
            let canceller = {
                let start = Arc::clone(&start);
                std::thread::spawn(move || {
                    let token_ptr = token_ptr;
                    start.wait();
                    // SAFETY: Test code: the token outlives this thread, joined before it is destroyed.
                    unsafe { kafka_CancellationToken_cancel(token_ptr.get() as *const _) };
                })
            };
            let registrar = std::thread::spawn(move || {
                let (token_ptr, state_ptr) = (token_ptr, state_ptr);
                start.wait();
                // SAFETY: Test code: the token and the `HookState` outlive both threads, joined
                // before either is dropped.
                unsafe {
                    kafka_CancellationToken_on_cancel(token_ptr.get() as *const _, Some(record_hook), state_ptr.get())
                };
            });
            canceller.join().unwrap();
            registrar.join().unwrap();
            assert_eq!(
                *ran.0.lock().unwrap(),
                [(1, true)],
                "the hook runs once, by the cancel or at once, the token cancelled either way"
            );
            // SAFETY: no thread uses the token any more.
            unsafe { kafka_CancellationToken_destroy(token) };
        }
    }

    /// A hook that blocks until the test releases it.
    struct Blocking {
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        returned: AtomicBool,
    }

    unsafe extern "C" fn blocking_hook(opaque: *mut c_void) {
        // SAFETY: Test code: `opaque` is the live `Blocking`.
        let state = unsafe { &*(opaque as *const Blocking) };
        state.entered.send(()).unwrap();
        state.release.lock().unwrap().recv().unwrap();
        state.returned.store(true, Ordering::SeqCst);
    }

    #[test]
    fn remove_on_cancel_waits_for_a_hook_running_on_another_thread() {
        let token = kafka_CancellationToken_new();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let state = Arc::new(Blocking {
            entered: entered_tx,
            release: std::sync::Mutex::new(release_rx),
            returned: AtomicBool::new(false),
        });
        let token_ptr = crate::ffi::callback_queue::SendPtr(token.cast());
        // SAFETY: Test code: `token` is live until destroyed after the joins; `state` outlives it.
        let id = unsafe {
            kafka_CancellationToken_on_cancel(token, Some(blocking_hook), Arc::as_ptr(&state) as *mut c_void)
        };
        let canceller = std::thread::spawn(move || {
            let token_ptr = token_ptr;
            // SAFETY: Test code: the token outlives this thread, joined before it is destroyed.
            unsafe { kafka_CancellationToken_cancel(token_ptr.get() as *const _) };
        });
        entered_rx.recv().unwrap();
        let remover = {
            let state = Arc::clone(&state);
            std::thread::spawn(move || {
                let token_ptr = token_ptr;
                // SAFETY: as above.
                unsafe { kafka_CancellationToken_remove_on_cancel(token_ptr.get() as *const _, id) };
                assert!(
                    state.returned.load(Ordering::SeqCst),
                    "remove_on_cancel returned before the hook did"
                );
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(!remover.is_finished(), "remove_on_cancel waits for the running hook");
        release_tx.send(()).unwrap();
        remover.join().unwrap();
        canceller.join().unwrap();
        // SAFETY: no thread uses the token any more.
        unsafe { kafka_CancellationToken_destroy(token) };
    }
}
