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

//! The per-client callbacks vector behind `__execute_callbacks` /
//! `__set_callbacks_notify` (CLAUDE.md §4, "Async variants of blocking
//! methods").
//!
//! No Rust thread ever runs a user callback. A `_cb` entry point, or a Rust
//! background task with something to deliver, pushes a closure onto the
//! client's [`CallbackQueue`]; the C caller drains it with the client's
//! `__execute_callbacks`, on whichever thread it chooses, and learns that there
//! is something to drain through the notify hook it registered with
//! `__set_callbacks_notify`. The hook fires once each time the vector goes from
//! empty to non-empty and may only *schedule* the drain (`call_soon_threadsafe`,
//! `uv_async_send`, a condition-variable signal), never run callbacks itself:
//! it is called from a Rust task.
//!
//! `CallbackQueue` has no Java counterpart (DoD #7): Java hands completions to
//! the caller's thread through `CompletableFuture` continuations, which C has
//! no equivalent for.

use std::collections::VecDeque;
use std::ffi::c_void;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError};
use std::thread::{self, ThreadId};

use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::common::Error;
use crate::ffi::client_gate::{self, CFunction, ClientGate};
use crate::ffi::producer::callback::DeliveryJob;

/// A queued callback invocation: the C function pointer, its arguments and the
/// ownership transfers it implies, baked into one closure so the queue holds
/// one element type.
pub(crate) type CallbackJob = Box<dyn FnOnce() + Send>;

/// What the vector holds: a boxed [`CallbackJob`], or the invocation of a
/// producer's delivery callback, stored inline so that queueing one, once per
/// record, allocates nothing (CLAUDE.md §13). Dropped without being run, a
/// job frees what it owns and calls nothing in C.
#[expect(
    clippy::large_enum_variant,
    reason = "a delivery is stored inline, once per record: boxing it would allocate per record (CLAUDE.md §13)"
)]
pub(crate) enum Job {
    Boxed(CallbackJob),
    Delivery(DeliveryJob),
}

impl Job {
    fn run(self) {
        match self {
            Job::Boxed(job) => job(),
            Job::Delivery(job) => job.run(),
        }
    }
}

/// The shape every `kafka_<pkg>_<Client>_callbacks_notify_fn_t` typedef has.
pub(crate) type NotifyFn = unsafe extern "C" fn(opaque: *mut c_void);

/// A raw pointer the C side owns, carried across threads untouched.
///
/// The queue never dereferences it: it is handed back to the C function it
/// was registered with, on the thread that drains the queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SendPtr(pub(crate) *mut c_void);

impl SendPtr {
    /// The pointer. Taking it through a method (not the field) makes a
    /// `move` closure capture the whole `Send` wrapper rather than the raw
    /// pointer field (edition 2021 disjoint captures).
    pub(crate) fn get(self) -> *mut c_void {
        self.0
    }
}

// SAFETY: the pointer is opaque to Rust; whoever registered it is responsible
// for the thread-safety of what it points at (the C side documents that
// callbacks may be executed from any thread the caller chooses).
unsafe impl Send for SendPtr {}
// SAFETY: as for `Send`: a shared `&SendPtr` only copies the pointer value out
// (`get`, the public field); Rust never reads or writes through it, so sharing
// the wrapper gives another thread nothing beyond the copy `Send` already allows.
unsafe impl Sync for SendPtr {}

/// The callbacks vector of one client handle.
pub(crate) struct CallbackQueue {
    pending: Mutex<VecDeque<Job>>,
    notify: Mutex<Option<(NotifyFn, SendPtr)>>,
    /// The client's gate ([`ClientGate`]): a call of the notify hook enters
    /// it, so the client's `_destroy` fails rather than waits while one runs
    /// on another thread, and none starts once it released the client.
    gate: Arc<ClientGate>,
    /// Signalled on every push, for a blocking wait that runs the queued
    /// callbacks while it waits for one of them to report.
    pushed: Notify,
    /// Held for the whole of [`execute`](Self::execute), so two drains of one
    /// queue never run callbacks concurrently.
    running: Mutex<()>,
    /// Signalled (to every waiter) each time a drain releases `running`, for a
    /// wait that found another thread draining
    /// ([`execute_unless`](Self::execute_unless)) and must not block on it.
    idle: Notify,
    /// The thread currently inside [`execute`](Self::execute), so a nested
    /// call from within a callback returns instead of deadlocking.
    owner: Mutex<Option<ThreadId>>,
    /// Set by [`release`](Self::release), read and written under `pending`'s
    /// lock so a push is either queued before the release, and dropped by it,
    /// or dropped at once after.
    released: AtomicBool,
    /// Cancelled by [`release`](Self::release), for the tasks that would
    /// otherwise wait to queue a callback nobody can run any more.
    released_token: CancellationToken,
    /// Cancelled by [`mark_client_stopped`](Self::mark_client_stopped) once
    /// a released client's background work is gone, so nothing completes a
    /// future of it any more: a blocking `KafkaFuture_get` waiting on one
    /// then answers instead of waiting forever (see `ffi::kafka_future`).
    client_stopped: CancellationToken,
    /// The callbacks the client still owes the caller: each one queued, each
    /// one a drain is running, and one per [`Ticket`] alive (a task, or a
    /// request on its way to one, that will queue a callback). While it is
    /// not 0 the `_err` twin of the client's `_destroy` fails
    /// (see [`release_gate`](Self::release_gate)).
    outstanding: Arc<AtomicUsize>,
}

/// A callback a client will queue later: taken where a `_cb` call, a
/// `get_cb` or a queued `send_cb` hands its completion to a task, and dropped
/// once that task has queued it (or has nothing to queue any more), so
/// [`CallbackQueue::outstanding`] counts it from the call until the callback
/// has run.
///
/// No Java counterpart (DoD #7): Java's completions are not queued for the
/// caller to run.
pub(crate) struct Ticket(Arc<AtomicUsize>);

impl Drop for Ticket {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Counts one job out of [`CallbackQueue::outstanding`] once it has run, a
/// panicking job's included.
///
/// No Java counterpart, as [`Ticket`].
struct JobRan<'a>(&'a AtomicUsize);

impl Drop for JobRan<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A C callback never unwinds into Rust (it is an `extern "C"` call), but
    // the Rust half of a job can panic while `execute` holds `running`, which
    // poisons it; the queue's invariants do not depend on the critical section
    // completing, and `Executing` restores the rest.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The snapshot [`CallbackQueue::execute`] is running, as an RAII guard: on
/// every exit, a panicking job's included, it clears the queue's `owner`, so
/// the thread is not left marked as executing (every later `execute` on it
/// would return 0 and run nothing), and it puts the jobs not yet run back at
/// the front of the vector in their order, so their callbacks still fire.
///
/// No Java counterpart: Java has no C callback vector (see the module docs).
struct Executing<'a> {
    queue: &'a CallbackQueue,
    remaining: std::vec::IntoIter<Job>,
}

impl Drop for Executing<'_> {
    fn drop(&mut self) {
        let unrun: Vec<Job> = self.remaining.by_ref().collect();
        // A callback that released the queue (its client's `_destroy`) leaves
        // the rest of the snapshot to be dropped, not run.
        if !unrun.is_empty() {
            let mut pending = lock(&self.queue.pending);
            if self.queue.released.load(Ordering::Relaxed) {
                drop(pending);
                self.queue.outstanding.fetch_sub(unrun.len(), Ordering::SeqCst);
                drop(unrun);
            } else {
                let was_empty = pending.is_empty();
                // The notify hook call announcing them counts as owed until it returned (see `push`).
                self.queue.outstanding.fetch_add(usize::from(was_empty), Ordering::SeqCst);
                for job in unrun.into_iter().rev() {
                    pending.push_front(job);
                }
                drop(pending);
                self.queue.pushed.notify_one();
                self.queue.notify_if(was_empty);
            }
        }
        *lock(&self.queue.owner) = None;
    }
}

/// The queue's `running` lock, held by a drain: on every exit, a panicking
/// job's included, it releases the lock and then wakes the waits for the
/// drain's end ([`CallbackQueue::idle`]).
///
/// No Java counterpart, as [`Executing`].
struct Running<'a> {
    queue: &'a CallbackQueue,
    guard: Option<MutexGuard<'a, ()>>,
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        self.queue.idle.notify_waiters();
    }
}

impl Default for CallbackQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl CallbackQueue {
    pub(crate) fn new() -> Self {
        Self::with_gate(Arc::new(ClientGate::new()))
    }

    /// The queue of a client whose gate is `gate`, shared with the client's
    /// C interfaces.
    pub(crate) fn with_gate(gate: Arc<ClientGate>) -> Self {
        Self {
            pending: Mutex::new(VecDeque::new()),
            notify: Mutex::new(None),
            gate,
            pushed: Notify::new(),
            running: Mutex::new(()),
            idle: Notify::new(),
            owner: Mutex::new(None),
            released: AtomicBool::new(false),
            released_token: CancellationToken::new(),
            client_stopped: CancellationToken::new(),
            outstanding: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Queues `job` and fires the notify hook when the vector was empty; once
    /// the queue is [released](Self::release), drops `job` without running it.
    pub(crate) fn push(&self, job: CallbackJob) {
        self.push_job(Job::Boxed(job));
    }

    /// [`Self::push`] for a delivery callback's invocation, which the vector
    /// stores as it is.
    pub(crate) fn push_delivery(&self, job: DeliveryJob) {
        self.push_job(Job::Delivery(job));
    }

    fn push_job(&self, mut job: Job) {
        let was_empty = {
            let mut pending = lock(&self.pending);
            // Numbered under the lock, so the numbers follow the queue's order; a job dropped
            // below is numbered too, and its drop registers its report.
            if let Job::Delivery(delivery) = &mut job {
                delivery.number();
            }
            if self.released.load(Ordering::Relaxed) {
                drop(pending);
                drop(job);
                return;
            }
            let was_empty = pending.is_empty();
            // The job, and on an empty-to-non-empty transition the call of the
            // notify hook that announces it, until it returned: a drain that
            // reads 0 then leaves no hook call running or about to start.
            self.outstanding.fetch_add(1 + usize::from(was_empty), Ordering::SeqCst);
            pending.push_back(job);
            was_empty
        };
        self.pushed.notify_one();
        self.notify_if(was_empty);
    }

    /// A [`Ticket`] for a callback the client will queue later.
    pub(crate) fn ticket(&self) -> Ticket {
        self.outstanding.fetch_add(1, Ordering::SeqCst);
        Ticket(Arc::clone(&self.outstanding))
    }

    /// How many callbacks the client still owes: queued, running in a drain,
    /// or still to be queued by a task that holds a [`Ticket`], plus a call of
    /// the notify hook announcing queued ones that has not returned yet. It
    /// never waits.
    pub(crate) fn outstanding(&self) -> usize {
        self.outstanding.load(Ordering::SeqCst)
    }

    /// The client's gate.
    pub(crate) fn gate(&self) -> &Arc<ClientGate> {
        &self.gate
    }

    /// Releases the client's gate for `export`, its `_destroy`, called on the
    /// handle covering the addresses `handle`
    /// ([`ClientGate::release`]). Besides what the gate refuses, the `_err`
    /// twin of the destroy fails, leaving the client as it was, while the
    /// client still owes callbacks ([`outstanding`](Self::outstanding)): its
    /// caller pumps the queue, so it runs them and destroys the client once
    /// none is owed. The entry point itself has no error to return
    /// (`confluent_kafka.h`, whose callers cannot run the queue): there the
    /// callbacks still owed are dropped by [`release`](Self::release).
    ///
    /// A callback a client task queues by itself between this check and the
    /// release (a delivery callback) is dropped: what waits for one keeps its
    /// client from being destroyed.
    pub(crate) fn release_gate(&self, export: &str, handle: Range<usize>) -> Result<(), Error> {
        let running_callback = self.is_executing_on_current_thread();
        self.gate.check_outside(export, &handle, running_callback)?;
        // First, so a hook call in flight, which is also owed, is reported as the function it is.
        self.gate.check_no_function_runs(export)?;
        if client_gate::in_err_twin() {
            let owed = self.outstanding();
            if owed != 0 {
                return Err(Error::local_illegal_state(format!(
                    "{export} called while the client still owes {owed} callback(s), queued, running or still \
                     to be queued by an operation in progress or announced by a notify hook call in flight: a \
                     client may be destroyed only once it owes none, so run them with its __execute_callbacks \
                     and destroy it then"
                )));
            }
        }
        self.gate.release(export, handle, running_callback)
    }

    /// Releases the queue, for a client's `_destroy`, which first released
    /// the client's [gate](Self::gate), so no call of the notify hook runs on
    /// another thread and none starts: no `__execute_callbacks` can run after
    /// it, so the callbacks still queued are dropped without being run, each
    /// freeing what it owns and calling nothing in C, and so is every callback
    /// queued later. The notify hook is cleared, and a drain running on
    /// another thread (a callback calling `_destroy`) runs nothing more once
    /// its current callback returns. It never waits.
    pub(crate) fn release(&self) {
        let dropped: Vec<Job> = {
            let mut pending = lock(&self.pending);
            self.released.store(true, Ordering::Relaxed);
            pending.drain(..).collect()
        };
        self.outstanding.fetch_sub(dropped.len(), Ordering::SeqCst);
        *lock(&self.notify) = None;
        self.released_token.cancel();
        drop(dropped);
    }

    /// Whether [`release`](Self::release) ran.
    pub(crate) fn is_released(&self) -> bool {
        self.released_token.is_cancelled()
    }

    /// Resolves once the queue is [released](Self::release); cancellation-safe.
    pub(crate) async fn released(&self) {
        self.released_token.cancelled().await;
    }

    /// Records that the background work of a released client is gone, at the
    /// end of what its `_destroy` left running: nothing completes a future of
    /// the client any more, so a blocking `KafkaFuture_get` still waiting on
    /// one answers what the future holds now, and a later one does not wait.
    pub(crate) fn mark_client_stopped(&self) {
        self.client_stopped.cancel();
    }

    /// Whether [`mark_client_stopped`](Self::mark_client_stopped) ran.
    pub(crate) fn is_client_stopped(&self) -> bool {
        self.client_stopped.is_cancelled()
    }

    /// Resolves once the client is stopped
    /// ([`mark_client_stopped`](Self::mark_client_stopped)); cancellation-safe.
    pub(crate) async fn client_stopped(&self) {
        self.client_stopped.cancelled().await;
    }

    /// Fires the notify hook when the vector has just gone from empty to
    /// non-empty.
    ///
    /// The hook runs after the registration's lock is released: a hook that
    /// waits (the Python binding's takes the GIL) must not hold up a push by
    /// the thread it waits for, such as a delivery callback the core fires
    /// inline in an entry point that tries the producer on the calling thread
    /// (`kafka_producer_Producer_send_with_callback_cb`) and that the binding
    /// calls with the GIL held. So two calls of the hook can overlap, when a
    /// drain runs between two pushes, and [`set_notify`](Self::set_notify)
    /// does not wait for a call in flight.
    ///
    /// On a transition, the caller counted the hook call as owed
    /// ([`outstanding`](Self::outstanding)) under the vector's lock; this
    /// counts it out once it returned, or once no hook was called.
    fn notify_if(&self, was_empty: bool) {
        if !was_empty {
            return;
        }
        let _announced = JobRan(&self.outstanding);
        // The gate is entered under the registration's lock, so a `_destroy`
        // that released the gate before this read sees no call start, and one
        // after it fails until the call returned.
        let registered = {
            let notify = lock(&self.notify);
            notify.and_then(|registered| self.gate.enter(CFunction::NotifyHook).map(|entered| (registered, entered)))
        };
        if let Some(((notify, opaque), _entered)) = registered {
            // SAFETY: the hook and its opaque pointer were registered together
            // by the C caller, who keeps the opaque alive until it destroys the
            // client; the destroy cannot release the client while this call
            // runs (the gate is entered); replacing the hook does not wait for
            // it.
            unsafe { notify(opaque.0) };
        }
    }

    /// Registers the hook fired on every empty-to-non-empty transition, or
    /// clears it with `None`. A call of the previous hook in flight runs to
    /// its end (see [`notify_if`](Self::notify_if)).
    pub(crate) fn set_notify(&self, notify: Option<NotifyFn>, opaque: *mut c_void) {
        *lock(&self.notify) = notify.map(|f| (f, SendPtr(opaque)));
    }

    /// Runs the callbacks queued so far, serially on the calling thread, and
    /// returns how many ran.
    ///
    /// Takes a snapshot of the vector first: a callback that queues another
    /// callback makes the vector go from empty to non-empty again, so the
    /// notify hook fires and the caller drains again later. Concurrent calls
    /// are serialized; a nested call from inside a running callback (same
    /// thread) returns 0 immediately instead of deadlocking.
    ///
    /// A job that panics unwinds out of this call (the client's
    /// `__execute_callbacks` guard reports it); [`Executing`] still clears the
    /// owner and puts the jobs it left unrun back at the front of the vector,
    /// so the next drain runs each of them once.
    pub(crate) fn execute(&self) -> i32 {
        if self.is_executing_on_current_thread() {
            return 0;
        }
        let _running = Running { queue: self, guard: Some(lock(&self.running)) };
        self.run_snapshot(&|| false)
    }

    /// [`execute`](Self::execute) for a wait that a cancel stops: checks
    /// `stop` before each callback and, once it holds, runs no further one,
    /// leaving those not run at the front of the vector for a later drain
    /// (each still fires once). A callback already running finishes first.
    /// When another thread is draining, returns `None` at once instead of
    /// waiting for it: the caller then waits for [`idle`](Self::idle), its
    /// own stop signal, or what that thread's callbacks complete. Otherwise
    /// returns how many callbacks ran.
    pub(crate) fn execute_unless(&self, stop: &dyn Fn() -> bool) -> Option<i32> {
        if self.is_executing_on_current_thread() {
            return Some(0);
        }
        let guard = match self.running.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        let _running = Running { queue: self, guard: Some(guard) };
        Some(self.run_snapshot(stop))
    }

    /// Runs the vector's current snapshot on the calling thread, which holds
    /// `running`, until `stop` holds; returns how many callbacks ran.
    fn run_snapshot(&self, stop: &dyn Fn() -> bool) -> i32 {
        *lock(&self.owner) = Some(thread::current().id());
        let snapshot: Vec<Job> = lock(&self.pending).drain(..).collect();
        let mut count = 0_i32;
        let mut executing = Executing { queue: self, remaining: snapshot.into_iter() };
        while !stop() && !self.is_released() {
            let Some(job) = executing.remaining.next() else { break };
            let _ran = JobRan(&self.outstanding);
            job.run();
            count = count.saturating_add(1);
        }
        drop(executing);
        count
    }

    /// A wait for the end of the drain running on another thread
    /// ([`execute_unless`](Self::execute_unless) returned `None`). Create it,
    /// and [`enable`](tokio::sync::futures::Notified::enable) it, before
    /// calling `execute_unless`, so a drain ending in between is not missed.
    pub(crate) fn idle(&self) -> tokio::sync::futures::Notified<'_> {
        self.idle.notified()
    }

    /// Whether the calling thread is inside [`execute`](Self::execute), that
    /// is, running one of the queued callbacks: a call made from a callback
    /// then cannot wait for another queued callback, since the nested
    /// `execute` it would need returns 0.
    pub(crate) fn is_executing_on_current_thread(&self) -> bool {
        *lock(&self.owner) == Some(thread::current().id())
    }

    /// Resolves once a job has been pushed since the last call (a permit is
    /// stored, so a push between a drain and this call is not lost).
    pub(crate) async fn pushed(&self) {
        self.pushed.notified().await;
    }

    /// Whether anything is queued.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        lock(&self.pending).is_empty()
    }

    /// How many callbacks are queued.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        lock(&self.pending).len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI32, Ordering};

    static NOTIFIES: AtomicI32 = AtomicI32::new(0);

    unsafe extern "C" fn count_notify(opaque: *mut c_void) {
        NOTIFIES.fetch_add(1, Ordering::SeqCst);
        // The opaque is the registered pointer, handed back untouched.
        // SAFETY: Test code: the only registration of this hook passes the boxed
        // `AtomicI32` of `notify_fires_once_per_empty_to_non_empty_transition`, which
        // outlives every push that can fire it (the hook is cleared before the box drops).
        let counter = unsafe { &*(opaque as *const AtomicI32) };
        counter.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn outstanding_counts_tickets_queued_and_running_callbacks() {
        let queue = Arc::new(CallbackQueue::new());
        assert_eq!(queue.outstanding(), 0);
        let ticket = queue.ticket();
        assert_eq!(queue.outstanding(), 1, "a ticket counts before its callback is queued");
        let seen = Arc::new(Mutex::new(None));
        {
            let (inner, seen) = (Arc::clone(&queue), Arc::clone(&seen));
            queue.push(Box::new(move || *seen.lock().unwrap() = Some(inner.outstanding())));
        }
        drop(ticket);
        assert_eq!(queue.outstanding(), 1, "the queued callback counts once its ticket is gone");
        assert_eq!(queue.execute(), 1);
        assert_eq!(*seen.lock().unwrap(), Some(1), "a running callback still counts");
        assert_eq!(queue.outstanding(), 0);

        // A panicking callback is counted out; the ones it left unrun stay counted.
        queue.push(Box::new(|| panic!("callback boom")));
        queue.push(Box::new(|| {}));
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| queue.execute())).is_err());
        assert_eq!(queue.outstanding(), 1);
        assert_eq!(queue.execute(), 1);
        assert_eq!(queue.outstanding(), 0);

        // The release drops what is queued, and a later push is not counted.
        queue.push(Box::new(|| {}));
        let late = queue.ticket();
        queue.release();
        assert_eq!(queue.outstanding(), 1, "only the ticket is left");
        queue.push(Box::new(|| {}));
        drop(late);
        assert_eq!(queue.outstanding(), 0);
    }

    #[test]
    fn execute_runs_queued_callbacks_in_order_and_returns_the_count() {
        let queue = CallbackQueue::new();
        let order = Arc::new(Mutex::new(Vec::new()));
        for i in 0..3 {
            let order = order.clone();
            queue.push(Box::new(move || order.lock().unwrap().push(i)));
        }
        assert!(!queue.is_empty());
        assert_eq!(queue.execute(), 3);
        assert_eq!(*order.lock().unwrap(), vec![0, 1, 2]);
        assert!(queue.is_empty());
        assert_eq!(queue.execute(), 0);
    }

    /// `release` drops the jobs queued before it without running them, and so
    /// every job pushed after it; what they own is freed.
    #[test]
    fn release_drops_the_queued_jobs_and_the_later_ones_unrun() {
        let queue = CallbackQueue::new();
        let ran = Arc::new(Mutex::new(Vec::new()));
        let owned = Arc::new(());
        let (before, kept) = (ran.clone(), owned.clone());
        queue.push(Box::new(move || {
            let _kept = kept;
            before.lock().unwrap().push("before");
        }));
        assert!(!queue.is_released());
        queue.release();
        assert!(queue.is_released());
        let (after, kept) = (ran.clone(), owned.clone());
        queue.push(Box::new(move || {
            let _kept = kept;
            after.lock().unwrap().push("after");
        }));
        assert_eq!(queue.execute(), 0);
        assert!(ran.lock().unwrap().is_empty(), "nothing ran");
        assert_eq!(Arc::strong_count(&owned), 1, "both jobs were dropped");
    }

    static HOOK_STARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    static HOOK_ENDED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

    unsafe extern "C" fn slow_notify(_opaque: *mut c_void) {
        HOOK_STARTED.store(true, Ordering::SeqCst);
        thread::sleep(std::time::Duration::from_millis(200));
        HOOK_ENDED.store(true, Ordering::SeqCst);
    }

    /// A call of the notify hook in flight on another thread makes the
    /// client's release fail at once, without waiting, and the queue stays
    /// usable; once the hook returned, the release succeeds.
    #[test]
    fn a_notify_hook_in_flight_fails_the_release_without_waiting() {
        let queue = Arc::new(CallbackQueue::new());
        queue.set_notify(Some(slow_notify), std::ptr::null_mut());
        let pusher = {
            let queue = Arc::clone(&queue);
            thread::spawn(move || queue.push(Box::new(|| {})))
        };
        while !HOOK_STARTED.load(Ordering::SeqCst) {
            thread::yield_now();
        }
        let started = std::time::Instant::now();
        let error = queue.gate().release("test_destroy", 0..0, false).unwrap_err();
        assert!(
            started.elapsed() < std::time::Duration::from_millis(100),
            "the release did not wait"
        );
        assert!(error.to_string().contains("(notify hook)"), "{error}");
        assert!(!HOOK_ENDED.load(Ordering::SeqCst));
        assert!(!queue.is_released());
        pusher.join().unwrap();
        assert_eq!(queue.execute(), 1, "the queue is still usable");
        queue.gate().release("test_destroy", 0..0, false).unwrap();
        queue.release();
        assert!(queue.is_released());
    }

    static SLOW_HOOK_IN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    static SLOW_HOOK_OUT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

    unsafe extern "C" fn announcing_notify(_opaque: *mut c_void) {
        SLOW_HOOK_IN.store(true, Ordering::SeqCst);
        while !SLOW_HOOK_OUT.load(Ordering::SeqCst) {
            thread::yield_now();
        }
    }

    /// A call of the notify hook counts as owed until it returned, even once
    /// another thread ran the job it announces: a drain that reads 0 leaves no
    /// hook call running, so the client's `_destroy` that follows is not
    /// refused for one.
    #[test]
    fn a_notify_hook_call_counts_as_owed_until_it_returned() {
        let queue = Arc::new(CallbackQueue::new());
        queue.set_notify(Some(announcing_notify), std::ptr::null_mut());
        let pusher = {
            let queue = Arc::clone(&queue);
            thread::spawn(move || queue.push(Box::new(|| {})))
        };
        while !SLOW_HOOK_IN.load(Ordering::SeqCst) {
            thread::yield_now();
        }
        assert_eq!(queue.execute(), 1, "the job runs while the hook announcing it still runs");
        assert_eq!(queue.outstanding(), 1, "the hook call is still owed");
        SLOW_HOOK_OUT.store(true, Ordering::SeqCst);
        pusher.join().unwrap();
        assert_eq!(queue.outstanding(), 0);
        queue.gate().release("test_destroy", 0..0, false).expect("no hook call runs");
    }

    static HOOK_CALLS_AFTER: AtomicI32 = AtomicI32::new(0);

    unsafe extern "C" fn counting_notify(_opaque: *mut c_void) {
        HOOK_CALLS_AFTER.fetch_add(1, Ordering::SeqCst);
    }

    /// Once the gate is released, the hook is not called any more, even
    /// before the queue itself is released.
    #[test]
    fn no_notify_hook_starts_after_the_gate_is_released() {
        let queue = CallbackQueue::new();
        queue.set_notify(Some(counting_notify), std::ptr::null_mut());
        queue.gate().release("test_destroy", 0..0, false).unwrap();
        queue.push(Box::new(|| {}));
        assert_eq!(HOOK_CALLS_AFTER.load(Ordering::SeqCst), 0);
        queue.release();
    }

    static SELF_REFUSED: Mutex<Option<String>> = Mutex::new(None);

    unsafe extern "C" fn destroying_notify(opaque: *mut c_void) {
        // SAFETY: Test code: the opaque is the queue registered with this hook, alive for the call.
        let queue = unsafe { &*(opaque as *const CallbackQueue) };
        let refused = queue.gate().release("test_destroy", 0..0, false).unwrap_err();
        *SELF_REFUSED.lock().unwrap() = Some(refused.to_string());
    }

    /// A notify hook that destroys its own client is refused: the client is
    /// inside its hook, and stays as it was; the destroy succeeds once the hook
    /// returned.
    #[test]
    fn a_notify_hook_may_not_release_its_own_client() {
        let queue = Arc::new(CallbackQueue::new());
        queue.set_notify(Some(destroying_notify), Arc::as_ptr(&queue) as *mut c_void);
        queue.push(Box::new(|| {}));
        let refused = SELF_REFUSED.lock().unwrap().take().expect("the hook ran");
        assert!(
            refused.contains("test_destroy called from inside the client's notify hook"),
            "{refused}"
        );
        assert!(!queue.gate().is_released());
        assert_eq!(queue.execute(), 1, "the queue is still usable");
        queue.gate().release("test_destroy", 0..0, false).expect("the hook returned");
    }

    /// A callback that releases its queue (its client's `_destroy`) stops the
    /// drain running it: the rest of the snapshot is dropped, not run.
    #[test]
    fn a_callback_releasing_the_queue_stops_the_drain() {
        let queue = Arc::new(CallbackQueue::new());
        let ran = Arc::new(Mutex::new(Vec::new()));
        let (first, q) = (ran.clone(), Arc::clone(&queue));
        queue.push(Box::new(move || {
            first.lock().unwrap().push("first");
            q.release();
        }));
        let second = ran.clone();
        queue.push(Box::new(move || second.lock().unwrap().push("second")));
        assert_eq!(queue.execute(), 1);
        assert_eq!(*ran.lock().unwrap(), ["first"]);
        assert!(queue.is_empty());
    }

    #[test]
    fn notify_fires_once_per_empty_to_non_empty_transition() {
        let queue = CallbackQueue::new();
        let opaque = Box::new(AtomicI32::new(0));
        let before = NOTIFIES.load(Ordering::SeqCst);
        queue.set_notify(Some(count_notify), &*opaque as *const AtomicI32 as *mut c_void);
        queue.push(Box::new(|| {}));
        queue.push(Box::new(|| {}));
        assert_eq!(opaque.load(Ordering::SeqCst), 1, "the second push finds the vector non-empty");
        assert_eq!(queue.execute(), 2);
        queue.push(Box::new(|| {}));
        assert_eq!(opaque.load(Ordering::SeqCst), 2, "fires again after a drain");
        assert_eq!(NOTIFIES.load(Ordering::SeqCst) - before, 2);
        queue.set_notify(None, std::ptr::null_mut());
        queue.push(Box::new(|| {}));
        assert_eq!(opaque.load(Ordering::SeqCst), 2, "cleared hook no longer fires");
        queue.execute();
    }

    #[test]
    fn a_callback_queuing_another_callback_leaves_it_for_the_next_drain() {
        let queue = Arc::new(CallbackQueue::new());
        let ran = Arc::new(AtomicI32::new(0));
        let (q, r) = (queue.clone(), ran.clone());
        queue.push(Box::new(move || {
            r.fetch_add(1, Ordering::SeqCst);
            let r = r.clone();
            q.push(Box::new(move || {
                r.fetch_add(10, Ordering::SeqCst);
            }));
        }));
        assert_eq!(queue.execute(), 1);
        assert_eq!(ran.load(Ordering::SeqCst), 1);
        assert_eq!(queue.execute(), 1);
        assert_eq!(ran.load(Ordering::SeqCst), 11);
    }

    #[test]
    fn a_nested_execute_from_inside_a_callback_returns_zero() {
        let queue = Arc::new(CallbackQueue::new());
        let nested = Arc::new(AtomicI32::new(-1));
        let (q, n) = (queue.clone(), nested.clone());
        queue.push(Box::new(move || {
            q.push(Box::new(|| {}));
            n.store(q.execute(), Ordering::SeqCst);
        }));
        assert_eq!(queue.execute(), 1);
        assert_eq!(nested.load(Ordering::SeqCst), 0, "the nested call neither runs nor deadlocks");
        assert_eq!(queue.execute(), 1, "the callback queued inside is left for the next drain");
    }

    #[test]
    fn only_the_thread_running_a_callback_is_executing() {
        let queue = Arc::new(CallbackQueue::new());
        assert!(!queue.is_executing_on_current_thread());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (q, s) = (queue.clone(), seen.clone());
        queue.push(Box::new(move || {
            let elsewhere = {
                let q = q.clone();
                thread::spawn(move || q.is_executing_on_current_thread()).join().unwrap()
            };
            s.lock().unwrap().push((q.is_executing_on_current_thread(), elsewhere));
        }));
        assert_eq!(queue.execute(), 1);
        assert_eq!(*seen.lock().unwrap(), [(true, false)]);
        assert!(!queue.is_executing_on_current_thread(), "cleared once the drain returned");
    }

    #[test]
    fn a_panicking_callback_leaves_the_queue_usable_and_the_rest_queued() {
        let queue = CallbackQueue::new();
        let ran = Arc::new(Mutex::new(Vec::new()));
        let r = ran.clone();
        queue.push(Box::new(move || r.lock().unwrap().push("first")));
        queue.push(Box::new(|| panic!("callback boom")));
        let r = ran.clone();
        queue.push(Box::new(move || r.lock().unwrap().push("third")));
        let r = ran.clone();
        queue.push(Box::new(move || r.lock().unwrap().push("fourth")));
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| queue.execute()));
        assert!(unwound.is_err(), "the job's panic unwinds out of execute");
        assert_eq!(*ran.lock().unwrap(), ["first"]);
        // The same thread is not left marked as executing: the next drain runs
        // the jobs the panic left unrun, in order, each once.
        assert_eq!(queue.execute(), 2);
        assert_eq!(*ran.lock().unwrap(), ["first", "third", "fourth"]);
        assert!(queue.is_empty());
        assert_eq!(queue.execute(), 0);
    }

    /// Counts into the registered counter only, leaving `NOTIFIES` to
    /// `notify_fires_once_per_empty_to_non_empty_transition`, which runs in
    /// parallel.
    unsafe extern "C" fn count_into_opaque(opaque: *mut c_void) {
        // SAFETY: Test code: the opaque is the `AtomicI32` the test registered,
        // alive until the hook is cleared.
        let counter = unsafe { &*(opaque as *const AtomicI32) };
        counter.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn requeued_callbacks_fire_the_notify_hook() {
        let queue = CallbackQueue::new();
        let opaque = Box::new(AtomicI32::new(0));
        queue.set_notify(Some(count_into_opaque), &*opaque as *const AtomicI32 as *mut c_void);
        queue.push(Box::new(|| panic!("callback boom")));
        queue.push(Box::new(|| {}));
        assert_eq!(opaque.load(Ordering::SeqCst), 1);
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| queue.execute()));
        assert!(unwound.is_err());
        assert_eq!(
            opaque.load(Ordering::SeqCst),
            2,
            "the vector went from empty to non-empty again"
        );
        queue.set_notify(None, std::ptr::null_mut());
        assert_eq!(queue.execute(), 1);
    }

    #[test]
    fn concurrent_drains_are_serialized() {
        let queue = Arc::new(CallbackQueue::new());
        let inside = Arc::new(AtomicI32::new(0));
        let max_inside = Arc::new(AtomicI32::new(0));
        for _ in 0..50 {
            let (inside, max_inside) = (inside.clone(), max_inside.clone());
            queue.push(Box::new(move || {
                let now = inside.fetch_add(1, Ordering::SeqCst) + 1;
                max_inside.fetch_max(now, Ordering::SeqCst);
                thread::yield_now();
                inside.fetch_sub(1, Ordering::SeqCst);
            }));
        }
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let q = queue.clone();
                thread::spawn(move || q.execute())
            })
            .collect();
        let total: i32 = handles.into_iter().map(|h| h.join().unwrap()).sum();
        assert_eq!(total, 50);
        assert_eq!(max_inside.load(Ordering::SeqCst), 1, "callbacks of one queue never overlap");
    }
}
